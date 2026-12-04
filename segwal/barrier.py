"""读者租约注册表 + 旧段清理屏障。

规则（对应需求“旧段清理必须等所有前置读者都越过它”）
----------------------------------------------------
每个读者（recovery / backup / archive）在读旧段之前先获取租约，租约里
记录 ``need_seg`` —— 它仍需要的最小段号。读者每越过一个段就
``advance(next_seg)``，读完 ``release``。

Reaper 判定段 ``s`` 可删除必须**同时**满足：

1. 段已封存（活动段绝不删）；
2. 归档高水位 ``archive.through_seg >= s``（该段已完整进入归档，
   连续归档要求该段所有帧已入流，封段交接要求整文件已拷贝）；
3. ``s`` 的最大 LSN 不超过最近检查点 LSN（已有快照覆盖）；
4. 没有任何 active 租约满足 ``need_seg <= s``（仍有前置读者需要它）。

为消除“规划候选 -> 执行 unlink”之间的迟到租约竞态，Reaper 在**每个段
unlink 前于同一把可重入锁内再次检查租约表**，并暴露 ``before_unlink``
钩子供场景注入“在清理窗口内迟到的恢复租约”。若租约在检查后到达，
回退路径是归档（归档只增不删），由 Recovery 从归档链读取。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from .control import ControlStore
from .wal import WAL


@dataclass
class ReapItem:
    seg: int
    bytes: int


@dataclass
class ReapReport:
    candidates: List[int] = field(default_factory=list)
    deleted: List[ReapItem] = field(default_factory=list)
    skipped: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def deleted_segs(self) -> List[int]:
        return [d.seg for d in self.deleted]

    @property
    def freed_bytes(self) -> int:
        return sum(d.bytes for d in self.deleted)


class LeaseRegistry:
    """持久化在控制文件状态中的读者屏障表（控制写本身是校验和+双副本）。"""

    def __init__(self, control: ControlStore, state: Dict[str, Any]):
        self.control = control
        self.state = state
        self.lock = threading.RLock()
        state.setdefault("readers", [])

    def _find(self, reader_id: str) -> Optional[Dict[str, Any]]:
        for r in self.state["readers"]:
            if r.get("id") == reader_id:
                return r
        return None

    def acquire(self, reader_id: str, kind: str, need_seg: int,
                step: int = 0, note: str = "") -> Dict[str, Any]:
        with self.lock:
            rec = self._find(reader_id)
            if rec is None:
                rec = {
                    "id": reader_id, "kind": kind,
                    "epoch": 1, "state": "active",
                    "acquired_step": step, "note": note,
                }
                self.state["readers"].append(rec)
            else:
                rec["epoch"] = int(rec.get("epoch", 1)) + 1
                rec["state"] = "active"
                rec["acquired_step"] = step
                rec["note"] = note
            rec["kind"] = kind
            rec["need_seg"] = int(need_seg)
            rec["last_step"] = step
            self.control.save(self.state)
            return dict(rec)

    def advance(self, reader_id: str, next_seg: int, step: int = 0) -> None:
        with self.lock:
            rec = self._find(reader_id)
            if rec is None:
                raise KeyError(f"unknown lease {reader_id}")
            rec["need_seg"] = int(next_seg)
            rec["last_step"] = step
            self.control.save(self.state)

    def release(self, reader_id: str, step: int = 0) -> None:
        with self.lock:
            rec = self._find(reader_id)
            if rec is None:
                return
            rec["state"] = "done"
            rec["released_step"] = step
            self.control.save(self.state)

    def active_leases(self) -> List[Dict[str, Any]]:
        with self.lock:
            return [dict(r) for r in self.state["readers"]
                    if r.get("state") == "active"]

    def is_pinned(self, seg_id: int) -> bool:
        """段 seg_id 是否被任一 active 租约需要（need_seg <= seg_id）。"""
        with self.lock:
            return any(r.get("state") == "active"
                       and int(r.get("need_seg", 1)) <= seg_id
                       for r in self.state["readers"])

    def pinned_segments(self) -> List[int]:
        pinned = set()
        with self.lock:
            for r in self.state["readers"]:
                if r.get("state") == "active":
                    pinned.update(range(int(r["need_seg"]), 1 << 30))
        return sorted(pinned)


class Reaper:
    def __init__(self, wal: WAL, control: ControlStore, state: Dict[str, Any],
                 leases: LeaseRegistry):
        self.wal = wal
        self.control = control
        self.state = state
        self.leases = leases
        # 注入钩子：在某个候选段 unlink 前于锁内调用，签名 (seg_id, reaper)
        self.before_unlink: Optional[Callable[[int, "Reaper"], None]] = None

    def plan(self) -> List[int]:
        """按当前持久状态计算可清理候选（不执行删除）。"""
        cp = self.state.get("checkpoint") or {}
        cp_lsn = int(cp.get("lsn", 0))
        through = int(self.state.get("archive", {}).get("through_seg", 0))
        candidates: List[int] = []
        for sid, info in sorted(self.wal.index.items()):
            if self.wal.active is not None and sid == self.wal.active.seg_id:
                continue  # 活动段
            if not info.sealed:
                continue
            if sid > through:
                continue  # 归档尚未完整覆盖
            if info.max_lsn > cp_lsn:
                continue  # 检查点快照尚未覆盖该段尾部
            candidates.append(sid)
        return candidates

    def run(self, step: int = 0) -> ReapReport:
        report = ReapReport(candidates=self.plan())
        changed = False
        for sid in report.candidates:
            path = self.wal.segment_path(sid)
            with self.leases.lock:
                # 第一道检查：已注册读者屏障。
                if self.leases.is_pinned(sid):
                    report.skipped.append(
                        {"seg": sid, "reason": "pinned",
                         "leases": [r["id"] for r in self.leases.active_leases()
                                    if int(r["need_seg"]) <= sid]})
                    continue

                # 注入点 / TOCTOU 窗口：钩子可能在此刻注册迟到租约。
                if self.before_unlink is not None:
                    self.before_unlink(sid, self)

                # 第二道检查：钩子之后复查，迟到租约同样保护该段。
                if self.leases.is_pinned(sid):
                    report.skipped.append(
                        {"seg": sid, "reason": "pinned-late",
                         "leases": [r["id"] for r in self.leases.active_leases()
                                    if int(r["need_seg"]) <= sid]})
                    continue

                if not path.exists():
                    continue
                size = path.stat().st_size
                path.unlink()
                self.wal.index.pop(sid, None)
                self.state.setdefault("reaped", []).append(
                    {"seg": sid, "step": step, "bytes": size})
                report.deleted.append(ReapItem(seg=sid, bytes=size))
                changed = True
        if changed or report.skipped:
            # 持久化清理审计；skipped 不改变状态但审计列表外的读者表可能已由
            # 租约自身保存，这里仅在有删除时落 generation。
            if report.deleted:
                self.control.save(self.state)
        return report
