#!/usr/bin/env python3
"""Segwal 原型的独立测试（标准库，无需 pytest）。

直接运行：python3 tests/test_segwal.py
退出码 0 表示全部通过。
"""

from __future__ import annotations

import io
import json
import random
import shutil
import sys
import tempfile
import traceback
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from segwal.archive import SealHandoffArchiver, ContinuousArchiver  # noqa: E402
from segwal.backup import SpanIndex  # noqa: E402
from segwal.barrier import Reaper  # noqa: E402
from segwal.control import ControlStore  # noqa: E402
from segwal.engine import Database  # noqa: E402
from segwal.errors import BackupSpanGap, ControlWriteInterrupted  # noqa: E402
from segwal.framing import (  # noqa: E402
    COMMIT,
    PUT,
    Record,
    encode_frame,
    iter_raw_frames,
    read_record,
    scan_segment_file,
    seg_name,
)
from segwal.lab import SCALES, SCENARIO_FUNCS, STRATEGIES  # noqa: E402
from segwal.recovery import Recovery  # noqa: E402


# ---- 小工具 -----------------------------------------------------------------
def fresh_root(prefix: str) -> Path:
    return Path(tempfile.mkdtemp(prefix=f"segwal-test-{prefix}-", dir="/tmp"))


def assert_true(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


# ---- 单元测试 ---------------------------------------------------------------
def test_record_header_field_order_with_large_txid() -> None:
    """回归：REC_HDR 必须是 <QIBQ（lsn,seg,rtype,txid），txid 可超过 255。"""
    rec = Record(lsn=123456, seg_id=7, rtype=PUT, txid=987654321,
                 body=b"abc")
    frame = encode_frame(rec)
    parsed = read_record(io.BytesIO(frame))
    assert_true(parsed is not None, "frame should parse")
    assert_true(parsed.lsn == 123456, f"lsn {parsed.lsn}")
    assert_true(parsed.seg_id == 7, f"seg_id {parsed.seg_id}")
    assert_true(parsed.rtype == PUT, f"rtype {parsed.rtype}")
    assert_true(parsed.txid == 987654321, f"txid {parsed.txid}")
    assert_true(parsed.body == b"abc", "body")


def test_truncated_tail_is_tolerated() -> None:
    root = fresh_root("tail")
    try:
        db = Database(root, max_segment_bytes=4096)
        tx = db.begin()
        tx.put("k1", "v1")
        tx.commit()
        db.wal.seal_current()
        db.close()

        seg = root / "wal" / seg_name(1)
        data = bytearray(seg.read_bytes())
        # 追加 7 字节半帧（帧头都不完整），扫描应保留完整记录并标记 truncated。
        seg.write_bytes(bytes(data) + b"FRM1\x00\x00")
        scan = scan_segment_file(seg)
        assert_true(scan.header_ok, "header ok")
        assert_true(len(scan.records) >= 3, f"records={len(scan.records)}")
        assert_true(scan.truncated, "truncated flag expected")

        # 字节流遍历（纯帧序列）同样停在半帧前。
        stream = b"".join(
            encode_frame(Record(lsn=i, seg_id=1, rtype=COMMIT, txid=100 + i))
            for i in range(1, 6))
        frames = list(iter_raw_frames(stream + b"FRM1\x00\x00"))
        assert_true(len(frames) == 5, f"stream frames={len(frames)}")
        # 从段文件偏移 SEG_HDR_SIZE 起遍历也应得到全部完整帧。
        from segwal.framing import SEG_HDR_SIZE
        seg_frames = list(iter_raw_frames(bytes(data), start=SEG_HDR_SIZE))
        assert_true(len(seg_frames) >= 3, f"seg frames={len(seg_frames)}")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_control_torn_write_falls_back_to_bak() -> None:
    root = fresh_root("ctl")
    try:
        store = ControlStore(root / "control" / "control.ctl")
        state = {"generation": 0, "value": "good-1"}
        store.save(state)
        assert_true(store.path.exists(), "primary exists")
        # 第二次保存时注入撕裂。
        from segwal.faults import FaultInjector
        faults = FaultInjector()
        store.faults = faults
        state2 = {"generation": 1, "value": "good-2"}
        faults.trigger_control_torn()
        try:
            store.save(state2)
            raise AssertionError("expected ControlWriteInterrupted")
        except ControlWriteInterrupted:
            pass
        assert_true(store.primary_is_torn(), "primary torn")

        loaded, info = store.load_ex()
        assert_true(info["source"] == "bak", f"source={info['source']}")
        assert_true(loaded["value"] == "good-1", f"loaded={loaded}")
        # 全新 ControlStore 模拟重启，结果一致。
        store2 = ControlStore(root / "control" / "control.ctl")
        state3, info2 = store2.load_ex()
        assert_true(info2["source"] == "bak" and state3["value"] == "good-1",
                    "restart fallback")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_cross_segment_tx_recovery_and_uncommitted_discard() -> None:
    root = fresh_root("cross")
    try:
        db = Database(root, max_segment_bytes=512, sync_commit=False)
        rng = random.Random(42)
        # 大量小事务制造自然跨段。
        oracle = {}
        for i in range(60):
            tx = db.begin()
            for j in range(6):
                k = f"k{rng.randrange(30):04d}"
                v = f"v{i}-{j}-{rng.randrange(1 << 20):06x}"
                tx.put(k, v)
                oracle[k] = v
            tx.commit()
        # 强制跨段命名事务。
        tx = db.begin()
        tx.put("half-a", "FIRST")
        db.force_segment_rotation()
        tx.put("half-b", "SECOND")
        tx.commit()
        oracle["half-a"] = "FIRST"
        oracle["half-b"] = "SECOND"
        # 一个未提交事务：其写入不得出现在恢复结果中。
        ghost = db.begin()
        ghost.put("ghost-key", "ghost-value")
        db.close()

        rec = Recovery(root, mode=None).recover(full=True)
        assert_true(rec.kv == oracle,
                    f"kv mismatch: recovered {len(rec.kv)} vs oracle {len(oracle)}; "
                    f"ghost={rec.kv.get('ghost-key')!r}")
        assert_true(rec.cross_segment_tx > 0, "cross-segment tx expected")
        assert_true("ghost-key" not in rec.kv, "uncommitted tx must be discarded")

        span = SpanIndex.build(root)
        crossing = span.crossing_txs()
        assert_true(len(crossing) > 0, "span index finds crossing tx")

        # 通过 body 内容定位 half-a 所属事务，验证其跨度为两段。
        from segwal.framing import decode_kv_body
        half_txid = None
        for recs in span.records_by_seg.values():
            for r in recs:
                if r.rtype == PUT:
                    key, _ = decode_kv_body(r.body, PUT)
                    if key == "half-a":
                        half_txid = r.txid
        assert_true(half_txid is not None, "half-a record found")
        ht = span.txs[half_txid]
        assert_true(ht.crosses_segments and ht.begin_seg != ht.commit_seg,
                    f"forced span {ht}")

        # 闭合校验：完整段集合通过；去掉起始段必须拒绝。
        all_segs = set(span.records_by_seg)
        span.validate_segment_set(all_segs)  # 不抛即通过
        gap = set(range(1, (ht.commit_seg or 1) + 1)) - {ht.begin_seg}
        try:
            span.validate_segment_set(gap)
            raise AssertionError("gap set should be rejected")
        except BackupSpanGap as e:
            assert_true(e.txid == half_txid, "gap error txid")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_lease_barrier_blocks_and_allows_reap() -> None:
    root = fresh_root("lease")
    try:
        db = Database(root, max_segment_bytes=768, sync_commit=False)
        for i in range(24):
            tx = db.begin()
            tx.put(f"k{i % 20:03d}", f"v{i}")
            tx.commit()
        db.checkpoint(step=0)
        arch = SealHandoffArchiver(db)
        arch.pump(step=0)
        reaper = Reaper(db.wal, db.control, db.state, db.leases)

        assert_true(len(reaper.plan()) > 0, "should have reapable candidates")
        db.leases.acquire("reader-1", "recovery", need_seg=1, step=1)
        rep = reaper.run(step=1)
        assert_true(rep.deleted_segs == [], f"lease must block: {rep.deleted_segs}")

        db.leases.advance("reader-1", next_seg=999, step=2)
        # advance 到 999 等价于所有段都已越过（need_seg > 任意段号）。
        rep2 = reaper.run(step=2)
        assert_true(len(rep2.deleted_segs) > 0,
                    f"after advance cleanup should run: {rep2}")
        assert_true(not (root / "wal" / seg_name(1)).exists(), "seg1 deleted")

        # 连续归档器同样可在该根上工作（独立根）。
        root2 = fresh_root("lease-ca")
        db2 = Database(root2, max_segment_bytes=768, sync_commit=False)
        for i in range(24):
            tx = db2.begin()
            tx.put(f"k{i % 20:03d}", f"v{i}")
            tx.commit()
        db2.checkpoint(step=0)
        ca = ContinuousArchiver(db2)
        ca.pump(step=0)
        assert_true((root2 / "archive" / "continuous" / "stream.wal").exists(),
                    "stream created")
        db2.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(root2, ignore_errors=True)


def test_smoke_matrix_all_scenarios_and_strategies() -> None:
    base = fresh_root("matrix")
    scale = SCALES["smoke"]
    failures = []
    try:
        for scn_name in SCENARIO_FUNCS:
            for mode in STRATEGIES:
                root = base / mode / scn_name
                try:
                    r = SCENARIO_FUNCS[scn_name](root, mode, scale)
                    bad = [c for c in r.get("checks", []) if not c.get("ok")]
                    if not r.get("ok") or bad:
                        failures.append(f"{scn_name}/{mode}: {[c['name'] for c in bad]} "
                                        f"{r.get('error','')}")
                except Exception as e:  # noqa: BLE001
                    failures.append(f"{scn_name}/{mode}: CRASH {e}\n"
                                    f"{traceback.format_exc()}")
        assert_true(not failures, "matrix failures:\n" + "\n".join(failures))
        # 关键产物存在性抽查。
        assert_true((base / "continuous" / "baseline" / "archive"
                     / "continuous" / "stream.wal").exists(), "CA stream artifact")
        assert_true(any((base / "seal_handoff" / "baseline" / "archive"
                         / "sealed").glob("seg-*.wal")), "SH segment artifacts")
        assert_true((base / "continuous" / "control_interrupt" / "control"
                     / "control.ctl.bak").exists(), "control bak artifact")
        assert_true((base / "seal_handoff" / "backup_closure" / "backup"
                     / "bk-safe" / "manifest.json").exists(), "backup manifest")
    finally:
        shutil.rmtree(base, ignore_errors=True)


# ---- 运行器 -----------------------------------------------------------------
def main() -> int:
    tests = [(name, obj) for name, obj in sorted(globals().items())
             if name.startswith("test_") and callable(obj)]
    passed = 0
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"PASS  {name}", flush=True)
            passed += 1
        except Exception:  # noqa: BLE001
            failed += 1
            print(f"FAIL  {name}", flush=True)
            traceback.print_exc()
    print(f"\n{passed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
