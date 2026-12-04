"""分段 WAL：段文件写入、按字节阈值轮转、启动扫描重建索引。

关键语义
--------
* LSN 全局单调递增，从 1 开始；重启后通过扫描所有段的最后一条记录恢复
  ``next_lsn``，因此 LSN 永不复用。
* 每个记录在 REC_HDR 中携带它被写入时的 ``seg_id`` —— 一个事务的
  BEGIN 与 COMMIT 可以落在不同段，跨段关系可直接从日志读出。
* 轮转发生在“写新记录之前发现放不下”时：先封存（close+fsync）旧段，
  再建新段，然后把**同一条记录**以新段号编码写入。因此不存在
  “记录被劈成两半”的段内撕裂，跨段只发生在事务的不同记录之间。
* 重新打开根目录时，编号最大的段以 append 模式作为活动段；其余段标记
  为 sealed。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

from .framing import (
    BEGIN,
    SEG_HDR_SIZE,
    Record,
    encode_frame,
    scan_segment_file,
    seg_name,
    seg_id_from_name,
    write_segment_header,
)


@dataclass
class SegmentInfo:
    seg_id: int
    path: Path
    created_lsn: int
    bytes_on_disk: int
    max_lsn: int = 0
    sealed: bool = True


class SegmentWriter:
    """单个段文件的追加写入器。"""

    def __init__(self, path: Path, seg_id: int, created_lsn: int,
                 existing_size: int = 0):
        self.path = Path(path)
        self.seg_id = seg_id
        self.created_lsn = created_lsn
        if existing_size > 0:
            self.fh = open(self.path, "ab")
            self.bytes_written = existing_size
        else:
            self.fh = open(self.path, "wb")
            write_segment_header(self.fh, seg_id, created_lsn)
            self.fh.flush()
            self.bytes_written = SEG_HDR_SIZE

    def write_frame(self, frame: bytes) -> None:
        self.fh.write(frame)
        self.bytes_written += len(frame)

    def flush(self) -> None:
        self.fh.flush()

    def fsync(self) -> None:
        os.fsync(self.fh.fileno())

    def close(self, sync: bool = True) -> None:
        if self.fh.closed:
            return
        self.fh.flush()
        if sync:
            os.fsync(self.fh.fileno())
        self.fh.close()


class WAL:
    def __init__(self, wal_dir: os.PathLike | str,
                 max_segment_bytes: int = 2048,
                 sync_commit: bool = True):
        self.dir = Path(wal_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.max_segment_bytes = int(max_segment_bytes)
        self.sync_commit = sync_commit
        self.index: Dict[int, SegmentInfo] = {}
        self.active: Optional[SegmentWriter] = None
        self.next_lsn = 1
        self._scan_existing()

    # ---- 启动重建 ---------------------------------------------------------
    def _scan_existing(self) -> None:
        paths = sorted(self.dir.glob("seg-*.wal"))
        for p in paths:
            sid = seg_id_from_name(p.name)
            if sid is None:
                continue
            scan = scan_segment_file(p)
            max_lsn = max((r.lsn for r in scan.records), default=0)
            info = SegmentInfo(
                seg_id=sid, path=p,
                created_lsn=scan.created_lsn or max_lsn,
                bytes_on_disk=p.stat().st_size,
                max_lsn=max_lsn, sealed=True,
            )
            self.index[sid] = info
            self.next_lsn = max(self.next_lsn, max_lsn + 1)

        if self.index:
            top = max(self.index)
            info = self.index[top]
            # 最高编号段视为可能仍在写入的活动段，以 append 重开。
            info.sealed = False
            self.active = SegmentWriter(
                info.path, top, info.created_lsn,
                existing_size=info.bytes_on_disk,
            )
        else:
            self._create_segment(1, created_lsn=1)

    def _create_segment(self, seg_id: int, created_lsn: int) -> SegmentWriter:
        path = self.dir / seg_name(seg_id)
        writer = SegmentWriter(path, seg_id, created_lsn)
        self.index[seg_id] = SegmentInfo(
            seg_id=seg_id, path=path, created_lsn=created_lsn,
            bytes_on_disk=writer.bytes_written, max_lsn=0, sealed=False,
        )
        self.active = writer
        return writer

    # ---- 轮转 / 封存 ------------------------------------------------------
    def rotate(self) -> int:
        """封存当前段并创建下一段；返回新段号。"""
        if self.active is not None:
            old_sid = self.active.seg_id
            self.active.close(sync=True)
            self.index[old_sid].sealed = True
        new_sid = (max(self.index) + 1) if self.index else 1
        self._create_segment(new_sid, created_lsn=self.next_lsn)
        return new_sid

    def seal_current(self) -> None:
        """封存当前活动段且不立即创建新段（收尾 / 归档前调用）。"""
        if self.active is not None:
            sid = self.active.seg_id
            self.active.close(sync=True)
            self.index[sid].sealed = True
            self.active = None

    def close(self) -> None:
        if self.active is not None:
            self.active.close(sync=False)
            self.active = None

    def segment_path(self, seg_id: int) -> Path:
        return self.dir / seg_name(seg_id)

    def segment_ids(self) -> List[int]:
        return sorted(self.index)

    @property
    def last_lsn(self) -> int:
        return self.next_lsn - 1

    # ---- 追加 -------------------------------------------------------------
    def append(self, rtype: int, txid: Optional[int], body: bytes = b"",
               force_segment: Optional[int] = None) -> Record:
        """追加一条记录。

        txid 为 None 时（BEGIN）以分配到的 LSN 作为事务 id —— LSN 全局
        唯一且单调，因此跨重启也不会出现 txid 撞车。
        """
        if self.active is None:
            # 已 seal_current 后再次写入：开一个新段。
            self._create_segment((max(self.index) + 1) if self.index else 1,
                                 created_lsn=self.next_lsn)

        lsn = self.next_lsn
        self.next_lsn += 1
        if txid is None:
            txid = lsn

        sid = self.active.seg_id
        rec = Record(lsn=lsn, seg_id=sid, rtype=rtype, txid=txid, body=body)
        frame = encode_frame(rec)

        # 大小阈值触发轮转：新记录（连同新段号）写入新段。
        if (force_segment is None
                and self.active.bytes_written > SEG_HDR_SIZE
                and self.active.bytes_written + len(frame) > self.max_segment_bytes):
            self.rotate()
            sid = self.active.seg_id
            rec = Record(lsn=lsn, seg_id=sid, rtype=rtype, txid=txid, body=body)
            frame = encode_frame(rec)

        self.active.write_frame(frame)
        self.active.flush()

        info = self.index[sid]
        info.max_lsn = lsn
        info.bytes_on_disk = self.active.bytes_written
        return rec

    def commit_fsync(self) -> None:
        if self.sync_commit and self.active is not None:
            self.active.fsync()

    # ---- 供扫描 / 诊断 ----------------------------------------------------
    def scan_all(self):
        """扫描全部段文件，返回 [(SegmentScan)]。"""
        from .framing import scan_segment_file as _scan
        return [_scan(p) for _sid, p in sorted(
            ((sid, self.segment_path(sid)) for sid in self.segment_ids())
        )]
