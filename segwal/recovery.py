"""恢复：加载控制文件（含撕裂回退）+ 快照，合并本地 WAL 与归档链，
按 LSN 排序重放，只提交有 COMMIT 的事务。

两种入口
--------
``recover(full=False)``  常规恢复：控制文件指向的快照 + 快照 LSN 之后的记录；
``recover(full=True)``   全链重放：忽略快照，从归档/本地日志起点重放全部
                         完整记录 —— 用于公平比较两种归档布局的恢复耗时，
                         也用于备份集/残缺链的恢复验证。

记录按 LSN 去重（同一条记录可能同时存在于本地段与归档），来源统计用于
证明“迟到读者从归档取回旧段”。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .control import ControlStore, fresh_state
from .framing import (
    BEGIN,
    COMMIT,
    DELETE,
    PUT,
    STREAM_HDR_SIZE,
    Record,
    decode_kv_body,
    scan_segment_file,
    scan_stream_file,
)


@dataclass
class RecoverResult:
    kv: Dict[str, str]
    elapsed_ms: float
    control_source: str = "fresh"
    control_note: str = ""
    snapshot_id: Optional[str] = None
    snapshot_lsn: int = 0
    records_seen: int = 0          # 去重后参与重放的记录数
    records_replayed_after_cp: int = 0
    committed_tx: int = 0
    aborted_or_open_tx: int = 0
    cross_segment_tx: int = 0
    segments_opened: int = 0
    bytes_read: int = 0
    local_records: int = 0
    archive_stream_records: int = 0
    archive_segment_records: int = 0
    local_segments: int = 0
    archive_segments: int = 0
    span_segments: Dict[int, set] = field(default_factory=dict)
    source_by_seg: Dict[int, str] = field(default_factory=dict)

    def summary(self) -> Dict[str, Any]:
        return {
            "elapsed_ms": round(self.elapsed_ms, 3),
            "control_source": self.control_source,
            "snapshot_id": self.snapshot_id,
            "snapshot_lsn": self.snapshot_lsn,
            "records_seen": self.records_seen,
            "committed_tx": self.committed_tx,
            "cross_segment_tx": self.cross_segment_tx,
            "segments_opened": self.segments_opened,
            "bytes_read": self.bytes_read,
            "local_records": self.local_records,
            "archive_stream_records": self.archive_stream_records,
            "archive_segment_records": self.archive_segment_records,
            "local_segments": self.local_segments,
            "archive_segments": self.archive_segments,
        }


class Recovery:
    def __init__(self, root: os.PathLike | str, mode: Optional[str] = None):
        self.root = Path(root)
        self.mode = mode  # 'continuous' | 'seal_handoff' | None(自动探测)

    # ---- 来源收集 ---------------------------------------------------------
    def _collect(self, cp_lsn: int) -> Tuple[List[Tuple[Record, str]], RecoverResult]:
        out: List[Tuple[Record, str]] = []
        stats = RecoverResult(kv={}, elapsed_ms=0.0)
        seen_lsn = set()

        def add(rec: Record, source: str, byte_len: int = 0) -> None:
            stats.bytes_read += byte_len
            if rec.lsn <= cp_lsn:
                return
            if rec.lsn in seen_lsn:
                return
            seen_lsn.add(rec.lsn)
            out.append((rec, source))
            stats.records_seen += 1
            stats.span_segments.setdefault(rec.txid, set()).add(rec.seg_id)
            stats.source_by_seg[rec.seg_id] = source
            if source == "wal":
                stats.local_records += 1
            elif source == "archive_stream":
                stats.archive_stream_records += 1
            else:
                stats.archive_segment_records += 1

        # 1) 本地 WAL 段（活动段尾部 / 尚未交接的段）
        wal_dir = self.root / "wal"
        for p in sorted(wal_dir.glob("seg-*.wal")) if wal_dir.exists() else []:
            scan = scan_segment_file(p)
            stats.segments_opened += 1
            stats.local_segments += 1
            stats.bytes_read += p.stat().st_size
            for rec in scan.records:
                add(rec, "wal")

        # 2a) 连续归档流
        stream = self.root / "archive" / "continuous" / "stream.wal"
        use_stream = self.mode == "continuous" or (
            self.mode is None and stream.exists())
        if use_stream and stream.exists():
            data = stream.read_bytes()
            stats.bytes_read += len(data)
            for rec in scan_stream_file(stream):
                add(rec, "archive_stream", 0)

        # 2b) 封段交接的归档段文件
        sdir = self.root / "archive" / "sealed"
        use_seg = self.mode == "seal_handoff" or (
            self.mode is None and sdir.exists())
        if use_seg and sdir.exists():
            for p in sorted(sdir.glob("seg-*.wal")):
                scan = scan_segment_file(p)
                stats.segments_opened += 1
                stats.archive_segments += 1
                stats.bytes_read += p.stat().st_size
                for rec in scan.records:
                    add(rec, "archive_segment")

        out.sort(key=lambda x: x[0].lsn)
        return out, stats

    # ---- 重放 -------------------------------------------------------------
    def recover(self, full: bool = False) -> RecoverResult:
        t0 = time.perf_counter()
        control = ControlStore(self.root / "control" / "control.ctl")
        state, info = control.load_ex()
        state = state or fresh_state()

        kv: Dict[str, str] = {}
        cp_lsn = 0
        snapshot_id = None
        if not full:
            cp = state.get("checkpoint")
            if cp:
                snap_path = self.root / cp.get("file", "")
                if snap_path.exists():
                    snap = json.loads(snap_path.read_text(encoding="utf-8"))
                    kv = dict(snap.get("kv", {}))
                    cp_lsn = int(snap.get("lsn", 0))
                    snapshot_id = snap.get("id")
                else:
                    # 控制指针指向的快照缺失：退化为全链重放。
                    cp_lsn = 0

        records, stats = self._collect(cp_lsn)
        stats.kv = kv
        stats.control_source = info.get("source", "fresh")
        stats.control_note = info.get("note", "")
        stats.snapshot_id = snapshot_id
        stats.snapshot_lsn = cp_lsn
        stats.records_replayed_after_cp = len(records)

        pending: Dict[int, List[tuple]] = {}
        committed: set = set()
        begin_tx: set = set()
        for rec, _src in records:
            if rec.rtype == BEGIN:
                begin_tx.add(rec.txid)
                pending.setdefault(rec.txid, [])
            elif rec.rtype in (PUT, DELETE):
                key, val = decode_kv_body(rec.body, rec.rtype)
                pending.setdefault(rec.txid, []).append((rec.rtype, key, val))
            elif rec.rtype == COMMIT:
                ops = pending.pop(rec.txid, [])
                for rtype, key, val in ops:
                    if rtype == PUT:
                        kv[key] = val  # type: ignore[assignment]
                    else:
                        kv.pop(key, None)
                committed.add(rec.txid)
            # ABORT / CHECKPOINT 无需应用

        stats.committed_tx = len(committed)
        stats.aborted_or_open_tx = len(begin_tx - committed)
        stats.cross_segment_tx = sum(
            1 for tx in committed if len(stats.span_segments.get(tx, ())) > 1
        )
        stats.elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return stats


# 便于 lab 调用的别名
def recover_root(root, mode=None, full=False) -> RecoverResult:
    return Recovery(root, mode).recover(full=full)
