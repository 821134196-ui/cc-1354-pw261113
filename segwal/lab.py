"""实验编排：在两种归档策略下运行同一组确定性场景，采集空间与恢复时间。

场景
----
1. baseline          真实跨段更新（含一个在事务中途强制轮转的命名事务）；
2. archive_pause     归档暂停 3 个批次，观察本地积压与恢复追赶；
3. control_interrupt 检查点控制文件写入中途撕裂 -> 重启 -> .bak 回退恢复；
4. late_lease        迟到恢复租约：清理窗口内竞态 + 清理后归档兜底；
5. backup_closure   安全备份集闭合校验/还原 + 缺前半段的残缺备份负面对照。

所有数字均来自真实文件系统与真实重放；空间为目录字节数采样，
恢复时间为墙钟多次测量的中位数。
"""

from __future__ import annotations

import platform
import random
import shutil
import statistics
import time
import traceback
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .archive import PumpReport, make_archiver
from .backup import (
    BackupManager,
    SpanIndex,
    build_gap_chain_root,
    restore_backup,
)
from .barrier import Reaper
from .control import ControlStore
from .engine import Database
from .errors import BackupSpanGap, ControlWriteInterrupted
from .faults import FaultInjector
from .framing import dir_size, seg_name
from .recovery import Recovery

# ---- 命名的跨段事务（场景中强制在事务中途轮转） -----------------------------
FORCED_A_KEY = "forced-span-a"
FORCED_A_VAL = "VALUE-FIRST-HALF"
FORCED_B_KEY = "forced-span-b"
FORCED_B_VAL = "VALUE-SECOND-HALF"


@dataclass
class Scale:
    name: str
    n_tx: int
    ops_per_tx: int
    key_space: int
    batch_tx: int
    max_seg_bytes: int
    recovery_repeats: int
    seed_base: int = 20261205


SCALES: Dict[str, Scale] = {
    "smoke": Scale("smoke", 48, 5, 40, 12, 768, 3),
    "demo": Scale("demo", 480, 8, 160, 48, 2048, 7),
    "large": Scale("large", 1000, 10, 240, 50, 2048, 5),
}

SCENARIO_NAMES = [
    "baseline",
    "archive_pause",
    "control_interrupt",
    "late_lease",
    "backup_closure",
]
STRATEGIES = ["continuous", "seal_handoff"]


def check(name: str, ok: bool, detail: Any = "") -> Dict[str, Any]:
    return {"name": name, "ok": bool(ok), "detail": str(detail)}


# ---- 流水线 bundle ---------------------------------------------------------
class Pipeline:
    def __init__(self, db: Database, mode: str):
        self.db = db
        self.mode = mode
        self.arch = make_archiver(mode, db)
        self.reaper = Reaper(db.wal, db.control, db.state, db.leases)
        self.backups = BackupManager(db.root, db.control, db.state)
        self.samples: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []

    @classmethod
    def create(cls, root: Path, mode: str, scale: Scale,
               faults: Optional[FaultInjector] = None) -> "Pipeline":
        db = Database(root, max_segment_bytes=scale.max_seg_bytes,
                      sync_commit=True, faults=faults)
        return cls(db, mode)

    def log(self, kind: str, **kw: Any) -> None:
        self.events.append({"kind": kind, **kw})


def _count_files(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(1 for _ in path.rglob("*") if _.is_file())


def sample_space(p: Pipeline, phase: str, step: Any) -> Dict[str, Any]:
    root = p.db.root
    wal_b = dir_size(root / "wal")
    arch_b = dir_size(root / "archive")
    ctl_b = dir_size(root / "control")
    bk_b = dir_size(root / "backup")
    through = int(p.db.state.get("archive", {}).get("through_seg", 0))
    overlap = 0
    overlap_segs: List[int] = []
    for sid, info in p.db.wal.index.items():
        if sid <= through and (root / "wal" / seg_name(sid)).exists():
            overlap += info.bytes_on_disk
            overlap_segs.append(sid)
    s = {
        "phase": phase,
        "step": step,
        "wal_bytes": wal_b,
        "archive_bytes": arch_b,
        "control_bytes": ctl_b,
        "backup_bytes": bk_b,
        "pipeline_bytes": wal_b + arch_b,
        "total_bytes": wal_b + arch_b + ctl_b + bk_b,
        "overlap_bytes": overlap,
        "overlap_segs": overlap_segs,
        "wal_segment_files": len(list((root / "wal").glob("seg-*.wal"))),
        "archive_files": _count_files(root / "archive"),
    }
    p.samples.append(s)
    return s


def summarize_space(samples: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not samples:
        return {}
    pipe = [s["pipeline_bytes"] for s in samples]
    return {
        "sample_count": len(samples),
        "final_pipeline_bytes": samples[-1]["pipeline_bytes"],
        "final_wal_bytes": samples[-1]["wal_bytes"],
        "final_archive_bytes": samples[-1]["archive_bytes"],
        "final_control_bytes": samples[-1]["control_bytes"],
        "final_backup_bytes": samples[-1]["backup_bytes"],
        "peak_pipeline_bytes": max(pipe),
        "peak_wal_bytes": max(s["wal_bytes"] for s in samples),
        "peak_archive_bytes": max(s["archive_bytes"] for s in samples),
        "pipeline_integral_bytes_tick": sum(pipe),
        "peak_overlap_bytes": max(s["overlap_bytes"] for s in samples),
        "overlap_integral_bytes_tick": sum(s["overlap_bytes"] for s in samples),
        "final_wal_segment_files": samples[-1]["wal_segment_files"],
        "final_archive_files": samples[-1]["archive_files"],
    }


# ---- 确定性负载 -------------------------------------------------------------
def gen_tx(db: Database, oracle: Dict[str, str], rng: random.Random,
           n_ops: int, key_space: int) -> None:
    tx = db.begin()
    for j in range(n_ops):
        key = f"k{rng.randrange(key_space):05d}"
        if rng.random() < 0.15:
            tx.delete(key)
            oracle.pop(key, None)
        else:
            val = f"v-{rng.randrange(1 << 30):08x}-{j}"
            tx.put(key, val)
            oracle[key] = val
    tx.commit()


def execute_forced_span(p: Pipeline, oracle: Dict[str, str],
                        rng: random.Random) -> Dict[str, Any]:
    """在一个打开的事务中强制轮转段，制造确定的跨段事务。"""
    tx = p.db.begin()
    tx.put(FORCED_A_KEY, FORCED_A_VAL)
    oracle[FORCED_A_KEY] = FORCED_A_VAL
    new_seg = p.db.force_segment_rotation()
    tx.put(FORCED_B_KEY, FORCED_B_VAL)
    oracle[FORCED_B_KEY] = FORCED_B_VAL
    tx.commit()
    info = {"txid": tx.txid, "rotate_to_seg": new_seg}
    p.log("forced_cross_segment_tx", **info)
    return info


def run_batch(p: Pipeline, oracle: Dict[str, str], rng: random.Random,
              batch_idx: int, n_tx: int, scale: Scale, *,
              paused: bool = False, checkpoint: bool = True,
              reap: bool = True) -> Dict[str, Any]:
    p.arch.paused = paused
    for _ in range(n_tx):
        gen_tx(p.db, oracle, rng, scale.ops_per_tx, scale.key_space)

    sample_space(p, "after_ops", batch_idx)
    # 关键：pump 在暂停标志仍置位时执行，归档本批次被跳过。
    rep: PumpReport = p.arch.pump(batch_idx)
    p.arch.paused = False
    sample_space(p, "after_archive", batch_idx)

    cp_id: Optional[str] = None
    cp_error: Optional[str] = None
    if checkpoint:
        try:
            cp_id = p.db.checkpoint(step=batch_idx)
        except ControlWriteInterrupted as e:
            cp_error = str(e)

    reap_report = p.reaper.run(step=batch_idx) if reap else None
    sample_space(p, "after_reap", batch_idx)

    event = {
        "kind": "batch", "batch": batch_idx, "tx": n_tx, "paused": paused,
        "pump_paused": rep.paused, "frames_appended": rep.frames_appended,
        "segments_handed": rep.segments_handed,
        "through_seg": rep.through_seg, "cursor_seg": rep.cursor_seg,
        "bytes_written_to_archive": rep.bytes_written,
        "checkpoint": cp_id, "checkpoint_error": cp_error,
        "reaped": reap_report.deleted_segs if reap_report else [],
        "reap_skipped": reap_report.skipped if reap_report else [],
        "reaped_bytes": reap_report.freed_bytes if reap_report else 0,
    }
    p.events.append(event)
    return event


def run_workload(p: Pipeline, oracle: Dict[str, str], rng: random.Random,
                 n_tx: int, scale: Scale, *, start_batch: int = 0,
                 pause_batches: Tuple[int, ...] = (),
                 cp_every: int = 1, reap: bool = True,
                 forced_after_batch: Optional[int] = None) -> Optional[Dict[str, Any]]:
    batch = start_batch
    done = 0
    forced_info: Optional[Dict[str, Any]] = None
    while done < n_tx:
        if forced_after_batch is not None and batch == forced_after_batch \
                and forced_info is None:
            forced_info = execute_forced_span(p, oracle, rng)
            sample_space(p, "forced_span", batch)
        chunk = min(scale.batch_tx, n_tx - done)
        run_batch(
            p, oracle, rng, batch, chunk, scale,
            paused=batch in pause_batches,
            checkpoint=((batch + 1) % cp_every == 0),
            reap=reap,
        )
        done += chunk
        batch += 1
    return forced_info


# ---- 收尾：封存 / 归档 / 检查点 / 清理 / 计时 ------------------------------
def benchmark_recovery(root: Path, mode: str, repeats: int) -> Dict[str, Any]:
    times: List[float] = []
    last: Optional[Recovery] = None
    for _ in range(repeats):
        r = Recovery(root, mode).recover(full=True)
        times.append(r.elapsed_ms)
        last = r
    assert last is not None
    return {
        "repeats": repeats,
        "times_ms": [round(t, 3) for t in times],
        "median_ms": round(statistics.median(times), 3),
        "min_ms": round(min(times), 3),
        "mean_ms": round(statistics.mean(times), 3),
        "records": last.records_seen,
        "committed_tx": last.committed_tx,
        "cross_segment_tx": last.cross_segment_tx,
        "segments_opened": last.segments_opened,
        "bytes_read": last.bytes_read,
        "archive_segments": last.archive_segments,
        "archive_stream_records": last.archive_stream_records,
        "local_records": last.local_records,
    }


def finish_pipeline(p: Pipeline, oracle: Dict[str, str], scale: Scale,
                    expect_forced: bool = True) -> Dict[str, Any]:
    p.db.wal.seal_current()
    final_rep = p.arch.pump(step=999)
    p.db.checkpoint(step=999)
    final_reap = p.reaper.run(step=999)
    sample_space(p, "final", 999)
    p.arch.close()

    rec_full = Recovery(p.db.root, p.mode).recover(full=True)
    rec_snap = Recovery(p.db.root, p.mode).recover(full=False)
    timing = benchmark_recovery(p.db.root, p.mode, scale.recovery_repeats)

    checks = [
        check("full_chain_replay_matches_oracle", rec_full.kv == oracle,
              f"recovered_keys={len(rec_full.kv)} oracle_keys={len(oracle)} "
              f"committed={rec_full.committed_tx} cross={rec_full.cross_segment_tx}"),
        check("snapshot_recovery_matches_oracle", rec_snap.kv == oracle,
              f"snapshot={rec_snap.snapshot_id} source={rec_snap.control_source} "
              f"replayed={rec_snap.records_replayed_after_cp}"),
        check("cross_segment_transactions_present", rec_full.cross_segment_tx > 0,
              f"{rec_full.cross_segment_tx} committed tx span >1 segment"),
    ]
    if expect_forced:
        checks.append(check(
            "forced_span_values_preserved",
            rec_full.kv.get(FORCED_A_KEY) == FORCED_A_VAL
            and rec_full.kv.get(FORCED_B_KEY) == FORCED_B_VAL,
            f"a={rec_full.kv.get(FORCED_A_KEY)!r} "
            f"b={rec_full.kv.get(FORCED_B_KEY)!r}"))
    return {
        "space": summarize_space(p.samples),
        "timing": timing,
        "full_summary": rec_full.summary(),
        "snapshot_elapsed_ms": round(rec_snap.elapsed_ms, 3),
        "checks": checks,
        "rec_full": rec_full,
        "final_reap": {"deleted": final_reap.deleted_segs,
                       "freed_bytes": final_reap.freed_bytes,
                       "pump_frames": final_rep.frames_appended,
                       "pump_handed": final_rep.segments_handed,
                       "through": final_rep.through_seg},
    }


def _rng_for(seed_base: int, mode: str, salt: int) -> random.Random:
    # 受控对比：同一情景下两种归档策略必须执行字节级相同的事务脚本
    # （相同的键/值/删除分布 → 相同的轮转点与跨段事务），故种子只由
    # 规模基种与情景盐决定，刻意不混入 mode。mode 仅用于保持调用点签名。
    _ = mode
    return random.Random(seed_base + salt)


def _result(scenario: str, mode: str, root: Path, checks: List[Dict[str, Any]],
            metrics: Dict[str, Any], p: Pipeline) -> Dict[str, Any]:
    ok = all(c["ok"] for c in checks)
    return {
        "scenario": scenario,
        "strategy": mode,
        "root": str(root),
        "ok": ok,
        "checks": checks,
        "metrics": metrics,
        "events": p.events,
        "space_series": p.samples,
    }


# ---- 场景 1：基线跨段更新 + 对比测量 ----------------------------------------
def scn_baseline(root: Path, mode: str, scale: Scale) -> Dict[str, Any]:
    p = Pipeline.create(root, mode, scale)
    rng = _rng_for(scale.seed_base, mode, 1)
    oracle: Dict[str, str] = {}
    forced = run_workload(p, oracle, rng, scale.n_tx, scale,
                          forced_after_batch=1)
    fin = finish_pipeline(p, oracle, scale)

    span = SpanIndex.build(root, mode)
    crossing = span.crossing_txs()
    forced_span = span.txs.get(forced["txid"]) if forced else None

    checks = list(fin["checks"])
    checks.append(check(
        "cross_segment_transactions_actually_occurred", len(crossing) > 0,
        f"{len(crossing)} committed transactions span >1 segment"))
    checks.append(check(
        "named_forced_tx_spans_two_segments",
        forced_span is not None and forced_span.crosses_segments
        and forced_span.begin_seg != forced_span.commit_seg,
        f"txid={forced['txid'] if forced else None} "
        f"begin_seg={forced_span.begin_seg if forced_span else None} "
        f"commit_seg={forced_span.commit_seg if forced_span else None} "
        f"segments={sorted(forced_span.segments) if forced_span else None}"))

    metrics = {
        "workload": asdict(scale),
        "cross_segment_tx_count": len(crossing),
        "forced_span": {
            "txid": forced["txid"] if forced else None,
            "rotate_to_seg": forced["rotate_to_seg"] if forced else None,
            "begin_seg": forced_span.begin_seg if forced_span else None,
            "commit_seg": forced_span.commit_seg if forced_span else None,
            "segments": sorted(forced_span.segments) if forced_span else None,
        },
        "space": fin["space"],
        "recovery": fin["timing"],
        "recovery_full": fin["full_summary"],
        "snapshot_recovery_ms": fin["snapshot_elapsed_ms"],
        "finalize": fin["final_reap"],
    }
    return _result("baseline", mode, root, checks, metrics, p)


# ---- 场景 2：归档暂停 -------------------------------------------------------
def scn_archive_pause(root: Path, mode: str, scale: Scale) -> Dict[str, Any]:
    p = Pipeline.create(root, mode, scale)
    rng = _rng_for(scale.seed_base, mode, 2)
    oracle: Dict[str, str] = {}
    n_batches = (scale.n_tx + scale.batch_tx - 1) // scale.batch_tx
    # 暂停窗口自适应规模：demo 下为批次 2/3/4，冒烟规模下收缩为 1/2。
    p_start = min(2, max(1, n_batches - 3))
    pause_batches = tuple(p_start + i for i in range(3)
                          if p_start + i <= n_batches - 2)
    run_workload(p, oracle, rng, scale.n_tx, scale, pause_batches=pause_batches)
    fin = finish_pipeline(p, oracle, scale, expect_forced=False)

    batch_events = [e for e in p.events if e.get("kind") == "batch"]
    paused_events = [e for e in batch_events if e.get("pump_paused")]
    pause_after_ops = [s for s in p.samples
                       if s["phase"] == "after_ops" and s["step"] in pause_batches]
    backlog_peak = max((s["wal_bytes"] for s in pause_after_ops), default=0)
    pre_pause = [s for s in p.samples
                 if s["phase"] == "after_reap" and s["step"] == pause_batches[0] - 1]
    pre_pause_wal = pre_pause[-1]["wal_bytes"] if pre_pause else 0
    resume_idx = pause_batches[-1] + 1
    resume_event = next((e for e in batch_events if e.get("batch") == resume_idx), None)

    checks = list(fin["checks"])
    checks.append(check("archive_pause_was_observed", len(paused_events) == len(pause_batches),
                        f"paused pump cycles={len(paused_events)}"))
    checks.append(check(
        "local_backlog_grew_during_pause", backlog_peak > max(pre_pause_wal * 2, 4096),
        f"pre_pause_wal={pre_pause_wal}B pause_peak_wal={backlog_peak}B"))
    checks.append(check(
        "catchup_after_resume_transferred_backlog",
        resume_event is not None and (
            resume_event["frames_appended"] > 0 or resume_event["segments_handed"] > 0),
        f"resume batch event={resume_event}"))
    checks.append(check(
        "cleanup_blocked_by_archive_horizon_during_pause",
        all(not e.get("reaped") for e in paused_events),
        "paused cycles must not reap segments beyond archive through"))

    metrics = {
        "pause_batches": list(pause_batches),
        "paused_pump_cycles": len(paused_events),
        "pre_pause_wal_bytes": pre_pause_wal,
        "pause_backlog_peak_wal_bytes": backlog_peak,
        "resume_catchup": {
            "frames_appended": resume_event["frames_appended"] if resume_event else 0,
            "segments_handed": resume_event["segments_handed"] if resume_event else 0,
            "bytes_written": resume_event["bytes_written_to_archive"] if resume_event else 0,
            "through_seg": resume_event["through_seg"] if resume_event else 0,
        },
        "space": fin["space"],
        "recovery": fin["timing"],
        "recovery_full": fin["full_summary"],
        "snapshot_recovery_ms": fin["snapshot_elapsed_ms"],
        "finalize": fin["final_reap"],
    }
    return _result("archive_pause", mode, root, checks, metrics, p)


# ---- 场景 3：控制文件写入中断 + 重启回退 ------------------------------------
def scn_control_interrupt(root: Path, mode: str, scale: Scale) -> Dict[str, Any]:
    p = Pipeline.create(root, mode, scale)
    rng = _rng_for(scale.seed_base, mode, 3)
    oracle: Dict[str, str] = {}

    # 前三批正常（每批检查点），建立 last-good .bak。
    run_workload(p, oracle, rng, 3 * scale.batch_tx, scale, start_batch=0)

    # 第 4 批：正常写数据 + 归档，但检查点控制写入被注入撕裂。
    run_batch(p, oracle, rng, 3, scale.batch_tx, scale,
             paused=False, checkpoint=False, reap=False)
    interrupt: Optional[ControlWriteInterrupted] = None
    p.db.faults.trigger_control_torn()
    try:
        p.db.checkpoint(step=3)
    except ControlWriteInterrupted as e:
        interrupt = e
    torn_observed = p.db.control.primary_is_torn()
    bak_state = None
    bak_gen = None
    try:
        bak_state = p.db.control.read_valid(p.db.control.bak)
        bak_gen = bak_state.get("generation")
    except Exception as e:  # noqa: BLE001
        bak_gen = f"unreadable: {e}"

    # 持久化撕裂物证：重启后的控制保存会覆写主控制文件，因此在关闭/重启前
    # 把 35% 撕裂态原样复制为 control.ctl.torn-sample，供事后检视不同完整度。
    torn_sample = root / "control" / "control.ctl.torn-sample"
    try:
        torn_sample.write_bytes(p.db.control.path.read_bytes())
        torn_sample_bytes = torn_sample.stat().st_size
        torn_sample_ok = torn_sample_bytes > 0
    except OSError as e:  # noqa: BLE001
        torn_sample_bytes = 0
        torn_sample_ok = False
        torn_sample_note = f"copy failed: {e}"
    else:
        torn_sample_note = f"{torn_sample.name} {torn_sample_bytes} B"

    # 模拟进程重启：关闭句柄，用同一根目录新建 Database（全新故障器）。
    p.arch.close()
    p.db.close()
    db2 = Database(root, max_segment_bytes=scale.max_seg_bytes,
                   sync_commit=True, faults=FaultInjector())
    p2 = Pipeline(db2, mode)
    p2.samples = p.samples
    p2.events = p.events

    rec_restart = Recovery(root, mode).recover(full=False)
    kv_matched_at_restart = rec_restart.kv == oracle
    # 真实重启语义：恢复完成后引擎以恢复出的 KV 继续服务。
    db2.kv = dict(rec_restart.kv)

    checks: List[Dict[str, Any]] = []
    checks.append(check("control_write_interrupt_injected", interrupt is not None,
                        str(interrupt)))
    checks.append(check("primary_control_is_torn_on_disk", torn_observed))
    checks.append(check("torn_control_sample_preserved", torn_sample_ok,
                        torn_sample_note))
    checks.append(check("last_good_bak_is_valid", bak_state is not None,
                       f"bak generation={bak_gen}"))
    checks.append(check(
        "restart_loads_bak_control", db2.control_source == "bak"
        and rec_restart.control_source == "bak",
        f"db_source={db2.control_source} recovery_source={rec_restart.control_source}"))
    checks.append(check(
        "recovery_after_control_fallback_matches_oracle", kv_matched_at_restart,
        f"recovered={len(rec_restart.kv)} oracle={len(oracle)} "
        f"snapshot={rec_restart.snapshot_id} replayed={rec_restart.records_replayed_after_cp} "
        f"restart_recovery_ms={round(rec_restart.elapsed_ms, 3)}"))

    # 重启后继续跑完剩余负载。
    remaining = scale.n_tx - 4 * scale.batch_tx
    if remaining > 0:
        run_workload(p2, oracle, rng, remaining, scale, start_batch=4)
    fin = finish_pipeline(p2, oracle, scale, expect_forced=False)
    checks.extend(fin["checks"])

    metrics = {
        "interrupt": {
            "bytes_written": interrupt.bytes_written if interrupt else None,
            "expected_bytes": interrupt.expected if interrupt else None,
            "torn_observed": torn_observed,
            "torn_sample": str(torn_sample),
            "torn_sample_bytes": torn_sample_bytes,
            "bak_generation": bak_gen,
        },
        "restart_recovery": rec_restart.summary(),
        "kv_matched_at_restart": kv_matched_at_restart,
        "space": fin["space"],
        "recovery": fin["timing"],
        "recovery_full": fin["full_summary"],
        "snapshot_recovery_ms": fin["snapshot_elapsed_ms"],
        "finalize": fin["final_reap"],
    }
    return _result("control_interrupt", mode, root, checks, metrics, p2)


# ---- 场景 4：迟到的恢复租约 -------------------------------------------------
def scn_late_lease(root: Path, mode: str, _scale: Scale) -> Dict[str, Any]:
    ls = Scale("lease-lab", n_tx=72, ops_per_tx=6, key_space=60,
               batch_tx=12, max_seg_bytes=768, recovery_repeats=5)
    p = Pipeline.create(root, mode, ls)
    rng = _rng_for(ls.seed_base, mode, 4)
    oracle: Dict[str, str] = {}
    # 工作负载期间不自动清理，把清理时机交给本场景的脚本化屏障扫描。
    run_workload(p, oracle, rng, ls.n_tx, ls, cp_every=2, reap=False)

    max_seg = max(p.db.wal.segment_ids())
    checks: List[Dict[str, Any]] = []

    # (a) 前置读者租约：need_seg=1，任何段都不能删。
    p.db.leases.acquire("recovery-early", "recovery", need_seg=1, step=10,
                       note="preceding recovery reader")
    rep0 = p.reaper.run(step=10)
    checks.append(check(
        "preceding_lease_blocks_all_cleanup", rep0.deleted_segs == [],
        f"candidates={rep0.candidates} deleted={rep0.deleted_segs}"))

    # (b) 前置读者越过前 4 个段，屏障水位推进到 5。
    advance_to = min(5, max_seg + 1)
    p.db.leases.advance("recovery-early", advance_to, step=11)

    # (c) 在 Reaper 规划后、unlink 前的窗口里，迟到租约注册。
    first_candidate = p.reaper.plan()[0]
    race = {"fired": False, "lease": None}

    def hook(sid: int, _reaper: Reaper) -> None:
        if not race["fired"] and sid == first_candidate:
            race["fired"] = True
            race["lease"] = p.db.leases.acquire(
                "recovery-late", "recovery", need_seg=1, step=12,
                note="late recovery lease registered inside reap window")
            p.db.faults.lease_races += 1

    p.reaper.before_unlink = hook
    rep1 = p.reaper.run(step=12)
    p.reaper.before_unlink = None
    late_skips = [s for s in rep1.skipped if s.get("reason") == "pinned-late"]
    checks.append(check(
        "late_lease_in_reap_window_pins_segment", bool(late_skips),
        f"first_candidate={first_candidate} skipped={rep1.skipped}"))
    checks.append(check(
        "pinned_old_segment_remains_on_local_disk",
        (root / "wal" / seg_name(first_candidate)).exists()))

    rec_race = Recovery(root, mode).recover(full=True)
    checks.append(check(
        "recovery_while_lease_held_matches_oracle", rec_race.kv == oracle,
        f"keys={len(rec_race.kv)}/{len(oracle)}"))

    # (d) 读者全部越过并释放 -> 清理正常进行。
    p.db.leases.release("recovery-late", step=13)
    p.db.leases.release("recovery-early", step=13)
    rep2 = p.reaper.run(step=13)
    seg1_gone = not (root / "wal" / seg_name(1)).exists()
    checks.append(check(
        "cleanup_proceeds_after_readers_cross",
        seg1_gone and len(rep2.deleted_segs) > 0,
        f"deleted={rep2.deleted_segs[:12]}{'...' if len(rep2.deleted_segs) > 12 else ''} "
        f"freed={rep2.freed_bytes}B"))

    # (e) 真正迟到的恢复租约：注册时旧段已被清理 -> 必须从归档链取回。
    p.db.leases.acquire("recovery-late-2", "recovery", need_seg=1, step=14,
                       note="lease arrives after local reclamation")
    rec_late = Recovery(root, mode).recover(full=True)
    archive_used = (rec_late.archive_stream_records > 0
                    or rec_late.archive_segment_records > 0)
    checks.append(check(
        "post_cleanup_late_reader_served_from_archive",
        rec_late.kv == oracle and archive_used,
        f"local_records={rec_late.local_records} "
        f"archive_stream={rec_late.archive_stream_records} "
        f"archive_seg={rec_late.archive_segment_records} "
        f"archive_segments={rec_late.archive_segments}"))
    p.db.leases.release("recovery-late-2", step=15)

    fin = finish_pipeline(p, oracle, ls, expect_forced=False)
    checks.extend(fin["checks"])

    metrics = {
        "lease_scale": asdict(ls),
        "max_segment_id": max_seg,
        "early_advance_to": advance_to,
        "race": {"fired": race["fired"], "first_candidate": first_candidate,
                 "rep1_deleted": rep1.deleted_segs, "rep1_skipped": rep1.skipped},
        "after_release_deleted": rep2.deleted_segs,
        "after_release_freed_bytes": rep2.freed_bytes,
        "post_cleanup_recovery": rec_late.summary(),
        "space": fin["space"],
        "recovery": fin["timing"],
        "recovery_full": fin["full_summary"],
        "snapshot_recovery_ms": fin["snapshot_elapsed_ms"],
        "finalize": fin["final_reap"],
    }
    return _result("late_lease", mode, root, checks, metrics, p)


# ---- 场景 5：备份闭合 -------------------------------------------------------
def scn_backup_closure(root: Path, mode: str, scale: Scale) -> Dict[str, Any]:
    p = Pipeline.create(root, mode, scale)
    rng = _rng_for(scale.seed_base, mode, 5)
    oracle: Dict[str, str] = {}
    forced = run_workload(p, oracle, rng, max(scale.batch_tx * 4, scale.n_tx // 2),
                          scale, forced_after_batch=1)
    run_workload(p, oracle, rng, scale.batch_tx * 2, scale, start_batch=4)
    fin = finish_pipeline(p, oracle, scale)
    checks = list(fin["checks"])

    bm = BackupManager(root, p.db.control, p.db.state)
    bk = bm.create_safe_backup("bk-safe", mode, step=20)
    man = bk.manifest
    forced_span_manifest = next(
        (s for s in man["span_closure"]["crossing_spans"]
         if s["txid"] == forced["txid"]), None)
    checks.append(check(
        "safe_backup_manifest_closure_ok",
        man["span_closure"]["ok"] and forced_span_manifest is not None,
        f"included={man['included_segments'][0]}..{man['included_segments'][-1]} "
        f"crossing={man['span_closure']['cross_segment_tx']} "
        f"forced={forced_span_manifest}"))
    backup_bytes = sum(f["bytes"] for f in man["files"])

    rec_rest, _man = restore_backup(bk.path, root / "restore")
    checks.append(check(
        "safe_backup_restore_matches_oracle", rec_rest.kv == oracle,
        f"restored_keys={len(rec_rest.kv)} oracle={len(oracle)} "
        f"control_source={rec_rest.control_source}"))
    checks.append(check(
        "restored_cross_segment_forced_writes",
        rec_rest.kv.get(FORCED_A_KEY) == FORCED_A_VAL
        and rec_rest.kv.get(FORCED_B_KEY) == FORCED_B_VAL,
        f"a={rec_rest.kv.get(FORCED_A_KEY)!r} b={rec_rest.kv.get(FORCED_B_KEY)!r}"))

    # 负面对照：只取提交段、删掉起始段的“新备份”必须被闭合校验拒绝。
    span = SpanIndex.build(root, mode)
    ft = span.txs.get(forced["txid"])
    gap_error: Optional[BackupSpanGap] = None
    gap_set = set(range(1, (ft.commit_seg or 1) + 1)) - {ft.begin_seg}
    try:
        span.validate_segment_set(gap_set)
    except BackupSpanGap as e:
        gap_error = e
    checks.append(check(
        "gap_backup_set_rejected", gap_error is not None
        and gap_error.txid == forced["txid"],
        str(gap_error) if gap_error else "no gap detected (BAD)"))

    # 把残缺链真正喂给恢复端：前半段写丢失（静默风险的实证）。
    gap_root = build_gap_chain_root(root, mode, ft.commit_seg or 1,
                                    root / "negative-gap")
    rec_gap = Recovery(gap_root, mode).recover(full=True)
    first_half_lost = rec_gap.kv.get(FORCED_A_KEY) != FORCED_A_VAL
    checks.append(check(
        "naive_gap_chain_actually_loses_first_half", first_half_lost,
        f"forced-a in gap recovery = {rec_gap.kv.get(FORCED_A_KEY)!r} "
        f"(expected {FORCED_A_VAL!r}); forced-b="
        f"{rec_gap.kv.get(FORCED_B_KEY)!r}"))

    metrics = {
        "safe_backup": {
            "id": bk.backup_id,
            "path": str(bk.path),
            "included_segments": man["included_segments"],
            "backup_bytes": backup_bytes,
            "files": [{"role": f["role"], "name": f["name"], "bytes": f["bytes"],
                       "sha256": f["sha256"][:16]} for f in man["files"]],
            "span_closure": man["span_closure"],
        },
        "restore": rec_rest.summary(),
        "negative_control": {
            "gap_set": sorted(gap_set),
            "error": str(gap_error) if gap_error else None,
            "gap_recovery": rec_gap.summary(),
            "first_half_value_after_gap_recovery": rec_gap.kv.get(FORCED_A_KEY),
        },
        "space": fin["space"],
        "recovery": fin["timing"],
        "recovery_full": fin["full_summary"],
        "snapshot_recovery_ms": fin["snapshot_elapsed_ms"],
        "finalize": fin["final_reap"],
    }
    return _result("backup_closure", mode, root, checks, metrics, p)


SCENARIO_FUNCS = {
    "baseline": scn_baseline,
    "archive_pause": scn_archive_pause,
    "control_interrupt": scn_control_interrupt,
    "late_lease": scn_late_lease,
    "backup_closure": scn_backup_closure,
}


# ---- 总编排 ----------------------------------------------------------------
def run_comparison(base_dir: str | Path = "experiments/runs",
                   scale_name: str = "demo",
                   progress: bool = True) -> Dict[str, Any]:
    scale = SCALES[scale_name]
    base = Path(base_dir)
    if base.exists():
        shutil.rmtree(base)
    base.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    results: Dict[str, Any] = {
        "tool": "segwal-prototype",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "machine": platform.machine(),
        },
        "scale": asdict(scale),
        "base_dir": str(base.resolve()),
        "strategies": {},
        "all_ok": True,
    }

    for mode in STRATEGIES:
        results["strategies"][mode] = {}
        for scn_name in SCENARIO_NAMES:
            root = base / mode / scn_name
            if progress:
                print(f"[run] {mode:14s} / {scn_name:18s} ...", flush=True)
            try:
                r = SCENARIO_FUNCS[scn_name](root, mode, scale)
            except Exception as e:  # noqa: BLE001
                r = {
                    "scenario": scn_name, "strategy": mode, "root": str(root),
                    "ok": False, "checks": [], "metrics": {}, "events": [],
                    "space_series": [], "error": repr(e),
                    "traceback": traceback.format_exc(),
                }
                if progress:
                    print(f"    !! scenario crashed: {e}", flush=True)
            results["strategies"][mode][scn_name] = r
            if not r.get("ok"):
                results["all_ok"] = False
            if progress:
                ncheck = len(r.get("checks", []))
                nok = sum(1 for c in r.get("checks", []) if c["ok"])
                rec = r.get("metrics", {}).get("recovery", {})
                med = rec.get("median_ms", "-")
                print(f"    checks {nok}/{ncheck} ok | "
                      f"full-replay median {med} ms | ok={r.get('ok')}",
                      flush=True)

    results["elapsed_s"] = round(time.perf_counter() - started, 2)
    if progress:
        print(f"[done] total {results['elapsed_s']}s  all_ok={results['all_ok']}",
              flush=True)
    return results
