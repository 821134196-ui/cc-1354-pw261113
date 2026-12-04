"""备份集与“跨段事务闭合”校验。

核心保证
--------
一个事务的 COMMIT 落在段 ``c``，其 BEGIN/前半段写可能落在更早的段 ``b``。
任何备份集只要包含了提交段 ``c``，就必须包含该事务涉及的**全部段**；
否则恢复时会出现“有提交记录、没有前半段变更”的事务（静默丢失）。

``SpanIndex`` 扫描整条日志链（本地 WAL + 归档，按 LSN 去重）建立
``txid -> 段集合 / 起止段``；``validate_segment_set`` 对候选备份段集合
做闭合检查，缺口直接抛 ``BackupSpanGap`` —— 安全备份创建前必须通过。

``create_safe_backup`` 只打包归档高水位之前的**连续前缀**（两种策略各自
的归档产物）并附带检查点快照与 sha256 清单；``restore_backup`` 把备份集
还原到新目录并跑 Recovery，用于端到端验证。
"""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from .control import ControlStore, fresh_state
from .errors import BackupSpanGap
from .framing import (
    COMMIT,
    BEGIN,
    STREAM_HDR,
    STREAM_HDR_SIZE,
    STREAM_MAGIC,
    Record,
    iter_raw_frames,
    scan_segment_file,
    seg_name,
)
from .recovery import Recovery


@dataclass
class TxSpan:
    txid: int
    begin_lsn: int = 0
    commit_lsn: Optional[int] = None
    begin_seg: int = 0
    commit_seg: Optional[int] = None
    segments: Set[int] = field(default_factory=set)
    records: int = 0

    @property
    def crosses_segments(self) -> bool:
        return len(self.segments) > 1


class SpanIndex:
    """扫描日志链，重建每个事务的跨段跨度。"""

    def __init__(self) -> None:
        self.txs: Dict[int, TxSpan] = {}
        self.records_by_seg: Dict[int, List[Record]] = {}

    def _add(self, rec: Record) -> None:
        tx = self.txs.setdefault(rec.txid, TxSpan(txid=rec.txid))
        tx.segments.add(rec.seg_id)
        tx.records += 1
        self.records_by_seg.setdefault(rec.seg_id, []).append(rec)
        if rec.rtype == BEGIN:
            tx.begin_lsn = rec.lsn
            tx.begin_seg = rec.seg_id
        elif rec.rtype == COMMIT:
            tx.commit_lsn = rec.lsn
            tx.commit_seg = rec.seg_id

    @classmethod
    def build(cls, root: os.PathLike | str, mode: Optional[str] = None) -> "SpanIndex":
        root = Path(root)
        idx = cls()
        seen_lsn: Set[int] = set()
        sources: List[List[Record]] = []

        wal_dir = root / "wal"
        if wal_dir.exists():
            for p in sorted(wal_dir.glob("seg-*.wal")):
                sources.append(scan_segment_file(p).records)

        stream = root / "archive" / "continuous" / "stream.wal"
        if (mode == "continuous" or (mode is None and stream.exists())) and stream.exists():
            data = stream.read_bytes()
            start = STREAM_HDR_SIZE if data[:8] == STREAM_MAGIC else 0
            sources.append([rec for _raw, rec in iter_raw_frames(data, start)])

        sdir = root / "archive" / "sealed"
        if (mode == "seal_handoff" or (mode is None and sdir.exists())) and sdir.exists():
            for p in sorted(sdir.glob("seg-*.wal")):
                sources.append(scan_segment_file(p).records)

        for recs in sources:
            for r in recs:
                if r.lsn in seen_lsn:
                    continue
                seen_lsn.add(r.lsn)
                idx._add(r)
        return idx

    def validate_segment_set(self, included: Set[int]) -> None:
        """若某已提交事务的提交段在集合中，则其所有段都必须在集合中。"""
        for tx in self.txs.values():
            if tx.commit_seg is None:
                continue  # 未提交事务不构成备份一致性要求
            if tx.commit_seg in included:
                missing = tx.segments - included
                if missing:
                    raise BackupSpanGap(
                        txid=tx.txid,
                        begin_seg=tx.begin_seg,
                        commit_seg=tx.commit_seg or -1,
                        missing_segments=missing,
                    )

    def crossing_txs(self) -> List[TxSpan]:
        return [t for t in self.txs.values()
                if t.commit_seg is not None and t.crosses_segments]


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class BackupResult:
    backup_id: str
    path: Path
    manifest: Dict[str, Any]


class BackupManager:
    def __init__(self, root: os.PathLike | str, control: ControlStore,
                 state: Dict[str, Any]):
        self.root = Path(root)
        self.control = control
        self.state = state
        self.backup_root = self.root / "backup"
        self.backup_root.mkdir(parents=True, exist_ok=True)

    def create_safe_backup(self, backup_id: str, mode: str,
                           step: int = 0) -> BackupResult:
        """创建闭合安全的备份集：归档连续前缀 + 快照 + 清单。"""
        h = int(self.state.get("archive", {}).get("through_seg", 0))
        included = set(range(1, h + 1))

        # 先做闭合校验（基于当前整条链），不通过则不落备份。
        span = SpanIndex.build(self.root, mode)
        span.validate_segment_set(included)

        bdir = self.backup_root / backup_id
        if bdir.exists():
            shutil.rmtree(bdir)
        files_dir = bdir / "files"
        files_dir.mkdir(parents=True)
        file_manifests: List[Dict[str, Any]] = []

        if mode == "continuous":
            src = self.root / "archive" / "continuous" / "stream.wal"
            dst = files_dir / "stream.wal"
            shutil.copy2(src, dst)
            file_manifests.append(self._file_entry("archive-stream", dst))
        else:
            sdir = self.root / "archive" / "sealed"
            for sid in sorted(included):
                src = sdir / seg_name(sid)
                if not src.exists():
                    raise BackupSpanGap(
                        txid=-1, begin_seg=sid, commit_seg=sid,
                        missing_segments=[sid])
                dst = files_dir / seg_name(sid)
                shutil.copy2(src, dst)
                file_manifests.append(self._file_entry(f"seg-{sid:08d}", dst))

        cp = self.state.get("checkpoint")
        snap_entry = None
        if cp:
            src_snap = self.root / cp["file"]
            if src_snap.exists():
                dst_snap = files_dir / "snapshot.json"
                shutil.copy2(src_snap, dst_snap)
                snap_entry = self._file_entry("snapshot", dst_snap)

        crossing = span.crossing_txs()
        manifest = {
            "backup_id": backup_id,
            "mode": mode,
            "created_step": step,
            "included_segments": sorted(included),
            "archive_through_seg": h,
            "checkpoint": cp,
            "files": file_manifests + ([snap_entry] if snap_entry else []),
            "span_closure": {
                "ok": True,
                "committed_tx": sum(1 for t in span.txs.values()
                                    if t.commit_seg is not None),
                "cross_segment_tx": len(crossing),
                "crossing_txids": [t.txid for t in crossing],
                "crossing_spans": [
                    {"txid": t.txid, "begin_seg": t.begin_seg,
                     "commit_seg": t.commit_seg, "segments": sorted(t.segments)}
                    for t in crossing
                ],
            },
        }
        (bdir / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8")

        self.state.setdefault("backups", []).append({
            "id": backup_id, "status": "complete", "mode": mode,
            "included_segments": sorted(included), "step": step,
        })
        self.control.save(self.state)
        return BackupResult(backup_id, bdir, manifest)

    @staticmethod
    def _file_entry(role: str, p: Path) -> Dict[str, Any]:
        return {"role": role, "name": p.name, "bytes": p.stat().st_size,
                "sha256": sha256_file(p)}


def restore_backup(backup_dir: os.PathLike | str, dest_root: os.PathLike | str
                   ) -> Tuple[RecoverResult, Dict[str, Any]]:
    """把备份集还原到全新目录并恢复，返回 (恢复结果, manifest)。"""
    bdir = Path(backup_dir)
    manifest = json.loads((bdir / "manifest.json").read_text(encoding="utf-8"))
    dest = Path(dest_root)
    if dest.exists():
        shutil.rmtree(dest)
    (dest / "control").mkdir(parents=True)
    (dest / "data").mkdir(parents=True)

    mode = manifest["mode"]
    files = bdir / "files"
    if mode == "continuous":
        adir = dest / "archive" / "continuous"
        adir.mkdir(parents=True)
        shutil.copy2(files / "stream.wal", adir / "stream.wal")
    else:
        adir = dest / "archive" / "sealed"
        adir.mkdir(parents=True)
        for sid in manifest["included_segments"]:
            shutil.copy2(files / seg_name(sid), adir / seg_name(sid))

    cp = manifest.get("checkpoint")
    state = fresh_state()
    state["archive"]["mode"] = mode
    state["archive"]["through_seg"] = manifest.get("archive_through_seg", 0)
    if cp and (files / "snapshot.json").exists():
        snap_id = cp["id"]
        shutil.copy2(files / "snapshot.json", dest / "data" / f"{snap_id}.json")
        state["checkpoint"] = {
            "id": snap_id, "lsn": cp["lsn"],
            "file": f"data/{snap_id}.json", "step": cp.get("step", 0),
        }
    ControlStore(dest / "control" / "control.ctl").save(state)

    result = Recovery(dest, mode).recover()
    return result, manifest


def build_gap_chain_root(src_root: os.PathLike | str, mode: str,
                         commit_seg: int, dest_root: os.PathLike | str) -> Path:
    """构造一个“只有提交段及之后、缺少起始段”的残缺日志根（负面对照）。

    封段模式：拷贝 seg >= commit_seg 的段文件；
    连续模式：从流中过滤出 seg_id >= commit_seg 的帧重写流。
    """
    src = Path(src_root)
    dest = Path(dest_root)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)

    if mode == "seal_handoff":
        adir = dest / "archive" / "sealed"
        adir.mkdir(parents=True)
        sdir = src / "archive" / "sealed"
        for p in sorted(sdir.glob("seg-*.wal")):
            sid = int(p.name[4:12])
            if sid >= commit_seg:
                shutil.copy2(p, adir / p.name)
    else:
        adir = dest / "archive" / "continuous"
        adir.mkdir(parents=True)
        stream = src / "archive" / "continuous" / "stream.wal"
        data = stream.read_bytes()
        start = STREAM_HDR_SIZE if data[:8] == STREAM_MAGIC else 0
        kept = bytearray(STREAM_HDR.pack(STREAM_MAGIC, 1))
        for raw, rec in iter_raw_frames(data, start):
            if rec.seg_id >= commit_seg:
                kept += raw
        (adir / "stream.wal").write_bytes(bytes(kept))
    return dest
