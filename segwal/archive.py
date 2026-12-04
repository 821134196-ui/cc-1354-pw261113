"""归档服务的两种策略。

``continuous``（连续归档）
    尾随 WAL 目录，按完整帧把记录**实时追加**到单一连续流
    ``archive/continuous/stream.wal``。归档端在任意时刻都可能只看到
    活动段的前缀（半帧由帧长度/CRC 截断保护，读取停在最后完整帧）。
    段高水位 ``through_seg`` 只在某个段**封存且被完整 drain** 后推进。

``seal_handoff``（封段再交接）
    只把**已封存**的段整文件拷贝到 ``archive/sealed/seg-XXXXXXXX.wal``
    （先写 ``.tmp``、fsync、再 atomic rename）。归档端永远只看到完整段；
    代价是封段 -> 拷贝 -> 可见之间存在交接窗口，且段文件数量多。

两种策略共享同一个归档高水位字段 ``archive.through_seg``，Reaper 据此
判断本地段是否已可清理。
"""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from .engine import Database
from .framing import (
    SEG_HDR_SIZE,
    STREAM_HDR,
    STREAM_HDR_SIZE,
    STREAM_MAGIC,
    STREAM_VERSION,
    dir_size,
    fsync_dir,
    read_frame_raw,
    seg_name,
)


@dataclass
class PumpReport:
    mode: str
    paused: bool = False
    segments_seen: int = 0
    segments_handed: int = 0
    frames_appended: int = 0
    bytes_written: int = 0
    through_seg: int = 0
    cursor_seg: int = 1
    note: str = ""
    events: List[str] = field(default_factory=list)


class Archiver:
    mode = "base"
    subdir = ""

    def __init__(self, db: Database):
        self.db = db
        self.root = db.root
        self.wal = db.wal
        self.control = db.control
        self.state = db.state
        self.dir = self.root / "archive" / self.subdir
        self.dir.mkdir(parents=True, exist_ok=True)
        self.paused = False
        self.pumps = 0
        self.total_bytes_archived = 0

    def pump(self, step: int = 0) -> PumpReport:
        raise NotImplementedError

    def close(self) -> None:
        pass

    def archive_bytes(self) -> int:
        return dir_size(self.root / "archive")


class ContinuousArchiver(Archiver):
    mode = "continuous"
    subdir = "continuous"
    STREAM_NAME = "stream.wal"

    def __init__(self, db: Database):
        super().__init__(db)
        self.stream_path = self.dir / self.STREAM_NAME
        a = self.state.setdefault("archive", {})
        self.cursor_seg = int(a.get("cursor_seg", 1) or 1)
        self.cursor_off = int(a.get("cursor_off", 0) or 0)
        if self.cursor_off < SEG_HDR_SIZE:
            self.cursor_off = SEG_HDR_SIZE  # 跳过段头
        self.stream_lsn = int(a.get("stream_lsn", 0) or 0)
        self.through = int(a.get("through_seg", 0) or 0)
        self._fh = None

    def _stream_fh(self):
        if self._fh is None:
            if self.stream_path.exists() and self.stream_path.stat().st_size >= STREAM_HDR_SIZE:
                self._fh = open(self.stream_path, "ab")
            else:
                self._fh = open(self.stream_path, "wb")
                self._fh.write(STREAM_HDR.pack(STREAM_MAGIC, STREAM_VERSION))
                self._fh.flush()
        return self._fh

    def pump(self, step: int = 0) -> PumpReport:
        self.pumps += 1
        rep = PumpReport(mode=self.mode, through_seg=self.through,
                         cursor_seg=self.cursor_seg)
        if self.paused:
            rep.paused = True
            rep.note = "archive paused"
            return rep

        out = self._stream_fh()
        while True:
            sid = self.cursor_seg
            path = self.wal.segment_path(sid)
            if not path.exists():
                rep.note = f"cursor segment {sid} not present yet"
                break
            rep.segments_seen += 1
            info = self.wal.index.get(sid)
            is_active = (self.wal.active is not None
                         and self.wal.active.seg_id == sid)

            with open(path, "rb") as sf:
                sf.seek(self.cursor_off)
                while True:
                    try:
                        raw = read_frame_raw(sf)
                    except Exception as e:  # 半帧/坏帧：停在最后完整帧
                        rep.events.append(f"seg{sid}:{type(e).__name__}@{sf.tell()}")
                        break
                    if raw is None:
                        break
                    out.write(raw)
                    rep.frames_appended += 1
                    rep.bytes_written += len(raw)
                    # 从帧 payload 解出 lsn（REC_HDR 前 8 字节）
                    self.stream_lsn = int.from_bytes(raw[FRAME_LSN_OFF:FRAME_LSN_OFF + 8],
                                                     "little")
                    self.cursor_off = sf.tell()

            out.flush()
            try:
                os.fsync(out.fileno())
            except OSError:
                pass

            file_size = path.stat().st_size
            drained_to_eof = self.cursor_off >= file_size
            sealed = bool(info is not None and info.sealed) and not is_active
            if sealed and drained_to_eof:
                # 该段完整进入流：推进段高水位与游标。
                self.through = sid
                self.cursor_seg = sid + 1
                self.cursor_off = SEG_HDR_SIZE
                rep.through_seg = self.through
                rep.cursor_seg = self.cursor_seg
                continue  # 处理下一段
            # 活动段只消费当前已完整的帧；或尾部有半帧：本轮结束。
            break

        self.state["archive"] = {
            "mode": self.mode,
            "through_seg": self.through,
            "cursor_seg": self.cursor_seg,
            "cursor_off": self.cursor_off,
            "stream_lsn": self.stream_lsn,
            "paused": False,
        }
        self.control.save(self.state)
        return rep

    def close(self) -> None:
        if self._fh is not None and not self._fh.closed:
            self._fh.flush()
            self._fh.close()
            self._fh = None


# 帧内 lsn 的偏移：FRAME_HDR(12) 之后即 REC_HDR 的 lsn u64。
FRAME_LSN_OFF = 12


class SealHandoffArchiver(Archiver):
    mode = "seal_handoff"
    subdir = "sealed"

    def __init__(self, db: Database):
        super().__init__(db)
        a = self.state.setdefault("archive", {})
        self.through = int(a.get("through_seg", 0) or 0)

    def pump(self, step: int = 0) -> PumpReport:
        self.pumps += 1
        rep = PumpReport(mode=self.mode, through_seg=self.through)
        if self.paused:
            rep.paused = True
            rep.note = "archive paused"
            return rep

        for sid, src in self.wal.index.items():
            if sid <= self.through:
                continue
            rep.segments_seen += 1
            # 只交接已封存段；遇到活动段（或未标记 sealed）即按序停止。
            if not src.sealed:
                rep.note = f"seg {sid} still active; handoff stops in order"
                break
            dst = self.dir / seg_name(sid)
            tmp = self.dir / (seg_name(sid) + ".tmp")
            with open(src.path, "rb") as fi, open(tmp, "wb") as fo:
                shutil.copyfileobj(fi, fo, length=65536)
                fo.flush()
                os.fsync(fo.fileno())
            os.replace(tmp, dst)
            fsync_dir(self.dir)
            self.through = sid
            size = dst.stat().st_size
            rep.segments_handed += 1
            rep.bytes_written += size
            self.total_bytes_archived += size
            rep.through_seg = self.through

        self.state["archive"] = {
            "mode": self.mode,
            "through_seg": self.through,
            "cursor_seg": self.through + 1,
            "cursor_off": 0,
            "stream_lsn": 0,
            "paused": False,
        }
        self.control.save(self.state)
        return rep


def make_archiver(mode: str, db: Database) -> Archiver:
    if mode == "continuous":
        return ContinuousArchiver(db)
    if mode == "seal_handoff":
        return SealHandoffArchiver(db)
    raise ValueError(f"unknown archive mode: {mode!r}")
