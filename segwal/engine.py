"""KV 事务引擎：写前日志 + 提交时应用 + 检查点快照。

事务语义（原型级，单进程单写者）
--------------------------------
* ``begin()`` 追加一条 BEGIN，其 LSN 即 txid；
* ``put/delete`` 立即把变更作为带 txid 的记录追加到当前段
  （段可能在任意两次写之间轮转 —— 这就是“事务从旧段开始、新段提交”）；
* ``commit()`` 追加 COMMIT、fsync 提交点，然后把本事务的变更应用到内存
  KV；崩溃恢复时只重放有 COMMIT 的事务，未提交事务的记录被丢弃；
* ``checkpoint()`` 在批边界（无活动事务）把完整 KV 写成不可变快照，
  并在控制文件中记录快照与对应的最后 LSN。
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from .control import ControlStore, fresh_state
from .faults import FaultInjector
from .framing import (
    BEGIN,
    COMMIT,
    DELETE,
    PUT,
    encode_kv_body,
)
from .barrier import LeaseRegistry
from .wal import WAL


class Transaction:
    def __init__(self, db: "Database", txid: int, begin_lsn: int):
        self.db = db
        self.txid = txid
        self.begin_lsn = begin_lsn
        self._ops: List[tuple] = []
        self._finished = False

    def put(self, key: str, value: str) -> "Transaction":
        body = encode_kv_body(key, value)
        self.db.wal.append(PUT, self.txid, body)
        self._ops.append(("put", key, value))
        return self

    def delete(self, key: str) -> "Transaction":
        body = encode_kv_body(key, None)
        self.db.wal.append(DELETE, self.txid, body)
        self._ops.append(("delete", key, None))
        return self

    def commit(self) -> None:
        if self._finished:
            return
        self.db.wal.append(COMMIT, self.txid)
        self.db.wal.commit_fsync()
        for op in self._ops:
            if op[0] == "put":
                _, key, value = op
                self.db.kv[key] = value
            else:
                _, key, _ = op
                self.db.kv.pop(key, None)
        self._finished = True
        self.db.active_tx_count -= 1

    def rollback(self) -> None:
        if self._finished:
            return
        from .framing import ABORT
        self.db.wal.append(ABORT, self.txid)
        self._finished = True
        self.db.active_tx_count -= 1

    def __enter__(self) -> "Transaction":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._finished:
            if exc_type is None:
                self.commit()
            else:
                self.rollback()


class Database:
    def __init__(self, root: os.PathLike | str,
                 max_segment_bytes: int = 2048,
                 sync_commit: bool = True,
                 faults: Optional[FaultInjector] = None):
        self.root = Path(root)
        (self.root / "wal").mkdir(parents=True, exist_ok=True)
        (self.root / "data").mkdir(parents=True, exist_ok=True)
        (self.root / "control").mkdir(parents=True, exist_ok=True)

        self.faults = faults or FaultInjector()
        self.control = ControlStore(self.root / "control" / "control.ctl",
                                    faults=self.faults)
        state, info = self.control.load_ex()
        self.control_source = info.get("source", "fresh")
        self.control_info = info
        self.state: Dict[str, Any] = state or fresh_state()

        self.wal = WAL(self.root / "wal",
                       max_segment_bytes=max_segment_bytes,
                       sync_commit=sync_commit)
        self.leases = LeaseRegistry(self.control, self.state)
        self.kv: Dict[str, str] = {}
        self.active_tx_count = 0

    @classmethod
    def open(cls, root: os.PathLike | str, **kwargs) -> "Database":
        """在已有根目录上打开（模拟进程重启后的新实例）。"""
        return cls(root, **kwargs)

    def begin(self) -> Transaction:
        rec = self.wal.append(BEGIN, None)
        self.active_tx_count += 1
        return Transaction(self, txid=rec.lsn, begin_lsn=rec.lsn)

    def force_segment_rotation(self) -> int:
        """测试/场景钩子：在事务进行中强制封段轮转。"""
        return self.wal.rotate()

    # ---- 检查点快照 -------------------------------------------------------
    def checkpoint(self, step: int = 0, cp_id: Optional[str] = None) -> str:
        if self.active_tx_count != 0:
            raise RuntimeError("checkpoint requires no open transaction")
        last_lsn = self.wal.last_lsn
        seq = int(self.state.get("cp_seq", 0)) + 1
        cp_id = cp_id or f"snap-{seq:04d}"
        rel_file = f"data/{cp_id}.json"
        snap_path = self.root / rel_file
        payload = {"id": cp_id, "lsn": last_lsn, "kv": self.kv}
        tmp = snap_path.with_name(snap_path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, snap_path)

        self.state["cp_seq"] = seq
        self.state["checkpoint"] = {
            "id": cp_id, "lsn": last_lsn, "file": rel_file, "step": step,
        }
        self.control.save(self.state)  # 故障注入可能在此抛 ControlWriteInterrupted
        return cp_id

    def close(self) -> None:
        self.wal.close()
