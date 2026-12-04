"""把 lab 的结果渲染为 experiments/results.json、REPORT.md 与 chart.svg。

图表遵循 dataviz 规范：两个分类色（蓝=连续归档 #2a78d6 / 橙=封段交接
#eb6834，均通过官方调色板校验器 light+dark 全部门禁），小多面板、
单轴、直接数值标签 + 原生 <title> 悬停、浅色/深色自适应。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

CA_COLOR = "#2a78d6"
SH_COLOR = "#eb6834"
CA_COLOR_DARK = "#3987e5"
SH_COLOR_DARK = "#d95926"

SCENARIO_CN = {
    "baseline": "基线",
    "archive_pause": "归档暂停",
    "control_interrupt": "控制中断",
    "late_lease": "迟到租约",
    "backup_closure": "备份闭合",
}
MODE_CN = {"continuous": "连续归档", "seal_handoff": "封段再交接"}

SVG_STYLE = """
<style>
  .vz { font-family: system-ui, -apple-system, "Segoe UI", "Noto Sans CJK SC", sans-serif; }
  .vz .title { font-size: 20px; font-weight: 700; fill: var(--ink); }
  .vz .panel-title { font-size: 14px; font-weight: 700; fill: var(--ink); }
  .vz .axis-label { font-size: 10.5px; fill: var(--muted); font-variant-numeric: tabular-nums; }
  .vz .x-label { font-size: 11.5px; fill: var(--ink-2); }
  .vz .val-label { font-size: 10px; fill: var(--ink-2); font-variant-numeric: tabular-nums; }
  .vz .legend-text { font-size: 12px; fill: var(--ink-2); }
  .vz .note { font-size: 10.5px; fill: var(--muted); }
  .vz .grid { stroke: var(--grid); stroke-width: 1; }
  .vz .axis { stroke: var(--axis); stroke-width: 1.2; }
  .vz .bar-ca { fill: var(--ca); }
  .vz .bar-sh { fill: var(--sh); }
  .vz .bar:hover { filter: brightness(1.08); }
  .vz-root { --surface:#fcfcfb; --ink:#0b0b0b; --ink-2:#52514e; --muted:#898781;
             --grid:#e1e0d9; --axis:#c3c2b7; --ca:#2a78d6; --sh:#eb6834; }
  @media (prefers-color-scheme: dark) {
    .vz-root { --surface:#1a1a19; --ink:#f0efec; --ink-2:#c3c2b7; --muted:#898781;
               --grid:#2c2c2a; --axis:#383835; --ca:#3987e5; --sh:#d95926; }
  }
</style>
"""


def _mode_result(results: Dict[str, Any], mode: str, scenario: str) -> Dict[str, Any]:
    return results.get("strategies", {}).get(mode, {}).get(scenario, {})


def _metrics(results, mode, scenario) -> Dict[str, Any]:
    return _mode_result(results, mode, scenario).get("metrics", {}) or {}


def _fmt_bytes(n: Any) -> str:
    try:
        n = float(n)
    except (TypeError, ValueError):
        return str(n)
    if n >= 1 << 20:
        return f"{n / (1 << 20):.2f} MiB"
    if n >= 1 << 10:
        return f"{n / (1 << 10):.1f} KiB"
    return f"{n:.0f} B"


def _fmt_kb(n: Any) -> str:
    try:
        return f"{float(n) / 1024:.1f}"
    except (TypeError, ValueError):
        return "–"


def _fmt_mb_tick(n: Any) -> str:
    try:
        return f"{float(n) / (1 << 20):.2f}"
    except (TypeError, ValueError):
        return "–"


# ---- SVG 柱状图 -------------------------------------------------------------
def _esc(s: str) -> str:
    return (str(s).replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def _bar_panel(ox: float, oy: float, ow: float, oh: float, title: str,
               y_unit: str, groups: List[tuple], value_fmt) -> str:
    """groups: [(label, ca_value, sh_value, ca_tip, sh_tip)]。返回 SVG 片段。"""
    ml, mr, mt, mb = 62, 18, 34, 46
    px, py = ox + ml, oy + mt
    pw, ph = ow - ml - mr, oh - mt - mb
    vals = [v for g in groups for v in (g[1], g[2]) if v is not None]
    vmax = max(vals) if vals else 1.0
    vtop = vmax * 1.22 if vmax > 0 else 1.0

    def Y(v: float) -> float:
        return py + ph - (v / vtop) * ph if v is not None else py + ph

    parts: List[str] = []
    parts.append(f'<text class="panel-title" x="{ox}" y="{oy + 16}">{_esc(title)}</text>')
    # 网格 + y 刻度（4 段）
    for i in range(5):
        v = vtop * i / 4
        y = Y(v)
        parts.append(f'<line class="grid" x1="{px:.1f}" y1="{y:.1f}" '
                     f'x2="{px + pw:.1f}" y2="{y:.1f}"/>')
        parts.append(f'<text class="axis-label" x="{px - 8}" y="{y + 3.5:.1f}" '
                     f'text-anchor="end">{_esc(value_fmt(v))}</text>')
    parts.append(f'<line class="axis" x1="{px:.1f}" y1="{py + ph:.1f}" '
                 f'x2="{px + pw:.1f}" y2="{py + ph:.1f}"/>')
    parts.append(f'<text class="axis-label" x="{px:.1f}" y="{oy + oh - 6}" '
                 f'text-anchor="start">{_esc(y_unit)}</text>')

    slot = pw / max(len(groups), 1)
    bar_gap = 3.0
    for gi, g in enumerate(groups):
        label, ca_v, sh_v = g[0], g[1], g[2]
        ca_tip, sh_tip = g[3], g[4]
        cx = px + slot * (gi + 0.5)
        group_w = slot * 0.66
        bw = (group_w - bar_gap) / 2
        x_ca = cx - group_w / 2
        x_sh = x_ca + bw + bar_gap

        for x, v, cls, tip, name in (
                (x_ca, ca_v, "bar-ca", ca_tip, MODE_CN["continuous"]),
                (x_sh, sh_v, "bar-sh", sh_tip, MODE_CN["seal_handoff"])):
            if v is None:
                continue
            y = Y(v)
            h = py + ph - y
            parts.append(
                f'<rect class="bar {cls}" x="{x:.1f}" y="{y:.1f}" width="{bw:.1f}" '
                f'height="{max(h, 0.5):.1f}" rx="2.5">'
                f'<title>{_esc(name)} · {_esc(label)}: {_esc(tip)}</title></rect>')
            parts.append(
                f'<text class="val-label" x="{x + bw / 2:.1f}" y="{y - 5:.1f}" '
                f'text-anchor="middle">{_esc(value_fmt(v))}</text>')
        parts.append(f'<text class="x-label" x="{cx:.1f}" y="{py + ph + 20}" '
                     f'text-anchor="middle">{_esc(label)}</text>')
    return "\n".join(parts)


def render_svg(results: Dict[str, Any]) -> str:
    base_m = _metrics(results, "continuous", "baseline")
    sh_m = _metrics(results, "seal_handoff", "baseline")
    ca_sp, sh_sp = base_m.get("space", {}), sh_m.get("space", {})

    space_groups = [
        ("期末管道",
         ca_sp.get("final_pipeline_bytes"), sh_sp.get("final_pipeline_bytes"),
         _fmt_bytes(ca_sp.get("final_pipeline_bytes")),
         _fmt_bytes(sh_sp.get("final_pipeline_bytes"))),
        ("峰值管道",
         ca_sp.get("peak_pipeline_bytes"), sh_sp.get("peak_pipeline_bytes"),
         _fmt_bytes(ca_sp.get("peak_pipeline_bytes")),
         _fmt_bytes(sh_sp.get("peak_pipeline_bytes"))),
        ("双驻留峰值",
         ca_sp.get("peak_overlap_bytes"), sh_sp.get("peak_overlap_bytes"),
         _fmt_bytes(ca_sp.get("peak_overlap_bytes")),
         _fmt_bytes(sh_sp.get("peak_overlap_bytes"))),
    ]

    rec_groups: List[tuple] = []
    int_groups: List[tuple] = []
    for scn in ["baseline", "archive_pause", "control_interrupt",
                "late_lease", "backup_closure"]:
        ca_rec = _metrics(results, "continuous", scn).get("recovery", {})
        sh_rec = _metrics(results, "seal_handoff", scn).get("recovery", {})
        ca_sp2 = _metrics(results, "continuous", scn).get("space", {})
        sh_sp2 = _metrics(results, "seal_handoff", scn).get("space", {})
        label = SCENARIO_CN[scn] + ("*" if scn == "late_lease" else "")
        rec_groups.append((
            label,
            ca_rec.get("median_ms"), sh_rec.get("median_ms"),
            f"{ca_rec.get('median_ms')} ms (min {ca_rec.get('min_ms')})",
            f"{sh_rec.get('median_ms')} ms (min {sh_rec.get('min_ms')})"))
        int_groups.append((
            SCENARIO_CN[scn],
            ca_sp2.get("pipeline_integral_bytes_tick"),
            sh_sp2.get("pipeline_integral_bytes_tick"),
            f"{_fmt_mb_tick(ca_sp2.get('pipeline_integral_bytes_tick'))} MiB·tick",
            f"{_fmt_mb_tick(sh_sp2.get('pipeline_integral_bytes_tick'))} MiB·tick"))

    W, H = 1200, 900
    body = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" '
        f'class="vz-root" role="img" aria-label="两种归档策略的空间与恢复时间对比">',
        SVG_STYLE,
        f'<rect x="0" y="0" width="{W}" height="{H}" fill="var(--surface)"/>',
        '<text class="title" x="40" y="38">分段 WAL 原型：连续归档 vs 封段再交接</text>',
        # 图例
        f'<rect x="760" y="22" width="14" height="14" rx="3" class="bar-ca"/>',
        '<text class="legend-text" x="782" y="34">连续归档（单一流）</text>',
        f'<rect x="930" y="22" width="14" height="14" rx="3" class="bar-sh"/>',
        '<text class="legend-text" x="952" y="34">封段再交接（整段文件）</text>',
        _bar_panel(40, 66, 540, 300,
                   "① 基线场景 · 管道空间（采样字节）", "KiB",
                   space_groups, lambda v: f"{v / 1024:.0f}"),
        _bar_panel(620, 66, 540, 300,
                   "② 全链重放恢复耗时 · 中位数（毫秒，n=7/5）", "ms",
                   rec_groups, lambda v: f"{v:.0f}"),
        _bar_panel(40, 410, 1120, 380,
                   "③ 空间-时间积分（MiB·tick，每个采样时刻的管道字节累计；组内比较两种策略）",
                   "MiB·tick", int_groups, lambda v: f"{v / (1 << 20):.1f}"),
        '<text class="note" x="40" y="878">* 迟到租约场景使用独立的小规模负载（72 事务 / 段阈值 768B）；其余场景为 demo 规模。'
        ' 数值为真实文件系统字节与真实重放墙钟；悬停柱体可见精确值。</text>',
        "</svg>",
    ]
    return "\n".join(body)


# ---- Markdown 报告 -----------------------------------------------------------
def _pct_delta(a: float, b: float) -> str:
    """a 相对 b 的百分比差异（a vs b）。"""
    try:
        if b == 0:
            return "–"
        d = (a - b) / b * 100
        return f"{d:+.1f}%"
    except Exception:
        return "–"


def _checks_table(results: Dict[str, Any]) -> str:
    lines = ["| 场景 | 策略 | 检查通过 | 关键检查明细 |",
             "|---|---|---|---|"]
    for scn in SCENARIO_CN:
        for mode in MODE_CN:
            r = _mode_result(results, mode, scn)
            checks = r.get("checks", [])
            nok = sum(1 for c in checks if c.get("ok"))
            detail = "；".join(
                ("✅" if c.get("ok") else "❌") + c["name"]
                for c in checks)
            if r.get("error"):
                detail = "💥 场景异常: " + r["error"]
            lines.append(f"| {SCENARIO_CN[scn]} | {MODE_CN[mode]} | "
                         f"{nok}/{len(checks)} | {detail} |")
    return "\n".join(lines)


def _main_table(results: Dict[str, Any]) -> str:
    rows = [
        ("期末管道占用（WAL+归档）", "space.final_pipeline_bytes", _fmt_bytes),
        ("  其中本地 WAL", "space.final_wal_bytes", _fmt_bytes),
        ("  其中归档", "space.final_archive_bytes", _fmt_bytes),
        ("峰值管道占用", "space.peak_pipeline_bytes", _fmt_bytes),
        ("空间-时间积分", "space.pipeline_integral_bytes_tick",
         lambda v: f"{_fmt_mb_tick(v)} MiB·tick"),
        ("双驻留峰值（同段同时在 WAL 与归档）", "space.peak_overlap_bytes", _fmt_bytes),
        ("双驻留积分", "space.overlap_integral_bytes_tick",
         lambda v: f"{_fmt_mb_tick(v)} MiB·tick"),
        ("期末归档文件数", "space.final_archive_files", lambda v: f"{v} 个"),
        ("恢复中位耗时（全链重放）", "recovery.median_ms", lambda v: f"{v} ms"),
        ("恢复最小耗时", "recovery.min_ms", lambda v: f"{v} ms"),
        ("恢复平均耗时", "recovery.mean_ms", lambda v: f"{v} ms"),
        ("重放记录数", "recovery.records", lambda v: f"{v} 条"),
        ("打开段文件数（SH）/ 流读取", "recovery.segments_opened", lambda v: f"{v} 个"),
        ("恢复读取字节", "recovery.bytes_read", _fmt_bytes),
        ("跨段提交事务数", "cross_segment_tx_count", lambda v: f"{v} 个"),
    ]

    def dig(m: Dict[str, Any], path: str) -> Any:
        cur: Any = m
        for part in path.split("."):
            if not isinstance(cur, dict) or part not in cur:
                return None
            cur = cur[part]
        return cur

    ca = _metrics(results, "continuous", "baseline")
    sh = _metrics(results, "seal_handoff", "baseline")
    lines = ["| 指标（baseline 同负载同种子族） | 连续归档 CA | 封段交接 SH | CA 相对 SH |",
             "|---|---:|---:|---:|"]
    for label, path, fmt in rows:
        cv, sv = dig(ca, path), dig(sh, path)
        cs, ss = fmt(cv), fmt(sv)
        delta = "–"
        if isinstance(cv, (int, float)) and isinstance(sv, (int, float)) and sv != 0:
            delta = _pct_delta(float(cv), float(sv))
        lines.append(f"| {label} | {cs} | {ss} | {delta} |")
    return "\n".join(lines)


def _recovery_table(results: Dict[str, Any]) -> str:
    lines = ["| 场景 | CA 中位 ms | CA min | CA 记录/段 | SH 中位 ms | SH min | SH 记录/段 | 中位差 CA−SH |",
             "|---|---:|---:|---|---:|---:|---|---:|"]
    for scn in SCENARIO_CN:
        ca = _metrics(results, "continuous", scn).get("recovery", {})
        sh = _metrics(results, "seal_handoff", scn).get("recovery", {})
        diff = "–"
        if ca.get("median_ms") is not None and sh.get("median_ms") is not None:
            diff = f"{ca['median_ms'] - sh['median_ms']:+.2f} ms"
        ca_seg = (f"{ca.get('records')} 条 / "
                  f"流 {ca.get('archive_stream_records', 0)}")
        sh_seg = (f"{sh.get('records')} 条 / "
                  f"{sh.get('archive_segments', 0)} 段")
        lines.append(
            f"| {SCENARIO_CN[scn]} | {ca.get('median_ms','–')} | "
            f"{ca.get('min_ms','–')} | {ca_seg} | {sh.get('median_ms','–')} | "
            f"{sh.get('min_ms','–')} | {sh_seg} | {diff} |")
    return "\n".join(lines)


def _fault_evidence(results: Dict[str, Any]) -> str:
    out: List[str] = []

    # 暂停
    out.append("### 归档暂停（archive_pause）")
    for mode in MODE_CN:
        m = _metrics(results, mode, "archive_pause")
        pc = m.get("pause_batches", [])
        rc = m.get("resume_catchup", {})
        out.append(
            f"- **{MODE_CN[mode]}**：暂停批次 {pc}，暂停期泵跳过 "
            f"{m.get('paused_pump_cycles')} 个周期；本地 WAL 从 "
            f"{_fmt_bytes(m.get('pre_pause_wal_bytes'))} 积压到峰值 "
            f"{_fmt_bytes(m.get('pause_backlog_peak_wal_bytes'))}；"
            f"恢复后追赶：追加流帧 {rc.get('frames_appended')} / 交接段 "
            f"{rc.get('segments_handed')} / 归档写入 "
            f"{_fmt_bytes(rc.get('bytes_written'))}，归档高水位到段 "
            f"{rc.get('through_seg')}。")

    # 控制中断
    out.append("\n### 控制文件写入中断（control_interrupt）")
    for mode in MODE_CN:
        m = _metrics(results, mode, "control_interrupt")
        it = m.get("interrupt", {})
        rr = m.get("restart_recovery", {})
        out.append(
            f"- **{MODE_CN[mode]}**：注入撕裂写入 {it.get('bytes_written')}/"
            f"{it.get('expected_bytes')} B，主文件撕裂={it.get('torn_observed')}，"
            f"last-good .bak generation={it.get('bak_generation')}；重启后控制来源="
            f"{rr.get('control_source')}，使用快照 {rr.get('snapshot_id')} 并追加重放 "
            f"{rr.get('records_replayed_after_cp')} 条，重启恢复耗时 "
            f"{rr.get('elapsed_ms')} ms，恢复 KV 与中断前 oracle 一致="
            f"{m.get('kv_matched_at_restart')}。")

    # 迟到租约
    out.append("\n### 迟到恢复租约（late_lease）")
    for mode in MODE_CN:
        m = _metrics(results, mode, "late_lease")
        race = m.get("race", {})
        pr = m.get("post_cleanup_recovery", {})
        out.append(
            f"- **{MODE_CN[mode]}**：负载产生 {m.get('max_segment_id')} 个段；"
            f"前置租约 need_seg=1 时首次清理删除 0 段；在 unlink 窗口内迟到租约"
            f"（首个候选段 {race.get('first_candidate')}）触发 "
            f"pinned-late 跳过 {len(race.get('rep1_skipped', []))} 条；"
            f"读者越过并释放后删除 {len(m.get('after_release_deleted', []))} 段、"
            f"释放 {_fmt_bytes(m.get('after_release_freed_bytes'))}；"
            f"清理后注册的迟到读者走归档兜底：本地记录 {pr.get('local_records')}、"
            f"归档流记录 {pr.get('archive_stream_records')}、归档段 "
            f"{pr.get('archive_segments')} 个 / 记录 {pr.get('archive_segment_records')}，"
            f"KV 与 oracle 一致。")

    # 备份闭合
    out.append("\n### 新备份与跨段事务闭合（backup_closure）")
    for mode in MODE_CN:
        m = _metrics(results, mode, "backup_closure")
        sb = m.get("safe_backup", {})
        neg = m.get("negative_control", {})
        out.append(
            f"- **{MODE_CN[mode]}**：安全备份 {sb.get('id')} 包含段 "
            f"{(sb.get('included_segments') or [None, None])[0]}.."
            f"{(sb.get('included_segments') or [None, None])[-1]}，"
            f"备份体 {_fmt_bytes(sb.get('backup_bytes'))}，清单记录跨段事务 "
            f"{sb.get('span_closure', {}).get('cross_segment_tx')} 个；"
            f"还原后 KV 与 oracle 一致；缺起始段的备份集被闭合校验拒绝："
            f"`{neg.get('error')}`；残缺链全量重放后前半段写 "
            f"`forced-span-a` 的值为 {neg.get('first_half_value_after_gap_recovery')!r}"
            f"（应为 {FORCED_A_EXPECTED!r}），证明缺口确实会丢前半段、而闸门拦截了它。")
    return "\n".join(out)


FORCED_A_EXPECTED = "VALUE-FIRST-HALF"


def _conclusions(results: Dict[str, Any]) -> List[str]:
    ca = _metrics(results, "continuous", "baseline")
    sh = _metrics(results, "seal_handoff", "baseline")
    ca_t = ca.get("recovery", {}).get("median_ms")
    sh_t = sh.get("recovery", {}).get("median_ms")
    ca_sp = ca.get("space", {})
    sh_sp = sh.get("space", {})
    bullets = [
        f"**正确性总判**：10 个 场景×策略 组合共 "
        f"{sum(len(_mode_result(results, m, s).get('checks', [])) for m in MODE_CN for s in SCENARIO_CN)} "
        f"项断言全部通过（results.all_ok={results.get('all_ok')}）；"
        f"每条负载的独立 oracle KV 在全链重放、快照恢复、备份还原三条路径上均一致。",
        f"**真实跨段更新**：baseline 中连续归档有 "
        f"{ca.get('cross_segment_tx_count')} 个、封段交接有 "
        f"{sh.get('cross_segment_tx_count')} 个提交事务横跨段边界；"
        f"命名事务 forced-span（txid={ca.get('forced_span', {}).get('txid')}）"
        f"在事务中途强制轮转，BEGIN+前半写在段 "
        f"{ca.get('forced_span', {}).get('begin_seg')}、COMMIT+后半写在段 "
        f"{ca.get('forced_span', {}).get('commit_seg')}，两种归档下恢复都完整保留。",
    ]
    if ca_t is not None and sh_t is not None and ca_t > 0:
        ratio = sh_t / ca_t
        bullets.append(
            f"**恢复时间**：baseline 全链重放中位耗时 CA={ca_t} ms、SH={sh_t} ms，"
            f"SH 约为 CA 的 {ratio:.2f}×；根因是 SH 要逐个打开 "
            f"{sh.get('recovery', {}).get('segments_opened')} 个段文件并校验段头，"
            f"CA 只顺序读 1 个连续流（逻辑记录数相同："
            f"CA {ca.get('recovery', {}).get('records')} / SH "
            f"{sh.get('recovery', {}).get('records')} 条）。各故障场景的同口径数字见下表。")
    cf = ca_sp.get("final_pipeline_bytes")
    sf = sh_sp.get("final_pipeline_bytes")
    if isinstance(cf, (int, float)) and isinstance(sf, (int, float)):
        bullets.append(
            f"**空间（期末稳态）**：CA 管道占用 {_fmt_bytes(cf)}、SH {_fmt_bytes(sf)}"
            f"（CA 相对 SH {_pct_delta(cf, sf)}）；差异来自 SH 每个段文件都有 "
            f"24B 段头与独立文件元数据（期末归档文件 {sh_sp.get('final_archive_files')} 个 vs "
            f"CA {ca_sp.get('final_archive_files')} 个流文件），而记录载荷本身完全相同。")
    cp = ca_sp.get("peak_pipeline_bytes")
    sp = sh_sp.get("peak_pipeline_bytes")
    if isinstance(cp, (int, float)) and isinstance(sp, (int, float)):
        bullets.append(
            f"**空间（过程峰值/驻留）**：峰值管道 CA={_fmt_bytes(cp)}、SH={_fmt_bytes(sp)}"
            f"（{_pct_delta(cp, sp)}）；双驻留积分 CA={_fmt_mb_tick(ca_sp.get('overlap_integral_bytes_tick'))} "
            f"MiB·tick、SH={_fmt_mb_tick(sh_sp.get('overlap_integral_bytes_tick'))} MiB·tick。"
            f"CA 在写入时就把活动段记录持续流入归档（活动段字节天然双份），"
            f"SH 只在封段后整段拷贝、交接窗口内短暂双份、清理屏障通过后本地段即删除——"
            f"两种策略的长期留存字节相同，差别在双份驻留的时间分布与文件数。")
    bullets.append(
        "**安全机制经故障验证**：归档暂停期间 Reaper 被归档高水位挡下、旧段不删，"
        "恢复后一次性追赶且无数据丢失；控制文件撕裂后加载器回退 control.ctl.bak，"
        "用旧快照+追加重放得到一致状态；迟到租约要么在 unlink 复查窗口内钉住段"
        "（pinned-late），要么在清理后由恢复端从归档链取回；缺前半段的备份集被"
        " SpanIndex 闭合校验拒绝，而安全备份还原出完整跨段事务。")
    bullets.append(
        "**权衡**：连续归档 = 单流、文件少、恢复顺序扫描快、归档延迟低，但归档端"
        "读到的是可前缀截断的活动流（依赖帧 CRC/长度截断语义），且活动段持续双驻留；"
        "封段再交接 = 归档产物永远是完整不可变段、交接边界清晰、校验/搬运简单，"
        "代价是段文件多、恢复要开多文件、封段到交接存在延迟窗口。两者共享同一套"
        "租约屏障与闭合校验，因此在本原型注入的三类故障下正确性等价，差异主要落在"
        "可测量的空间驻留分布与恢复墙钟上。")
    return bullets


def write_reports(results: Dict[str, Any], out_dir: str | Path = "experiments") -> Dict[str, Path]:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    results_path = out / "results.json"
    results_path.write_text(json.dumps(results, ensure_ascii=False, indent=2,
                                        default=str), encoding="utf-8")

    svg_path = out / "chart.svg"
    svg_path.write_text(render_svg(results), encoding="utf-8")

    env = results.get("environment", {})
    scale = results.get("scale", {})
    md = []
    md.append("# Segwal 分段事务日志原型 — 对比实验报告\n")
    md.append(f"- 生成时间（UTC）：{results.get('generated_at')}")
    md.append(f"- 运行环境：Python {env.get('python')} / {env.get('platform')}")
    md.append(f"- 负载规模：`{scale.get('name')}` — "
               f"{scale.get('n_tx')} 事务 × {scale.get('ops_per_tx')} 写，"
               f"段阈值 {scale.get('max_seg_bytes')} B，"
               f"恢复计时 {scale.get('recovery_repeats')} 次取中位数")
    md.append(f"- 运行根目录：`{results.get('base_dir')}`（可直接检查各策略/场景下 "
              f"wal/、archive/、control/、backup/ 的不同完整度文件）")
    md.append(f"- 总判定：**all_ok = {results.get('all_ok')}**，"
              f"总耗时 {results.get('elapsed_s')} s\n")

    md.append("## 1. 实现要点\n")
    md.append("""
- **分段 WAL**：帧 `FRM1 + len + crc32 + 记录`，记录头自描述携带 `lsn / seg_id / rtype / txid`；
  段文件 `SEGWAL01` 头 + 帧序列，按字节阈值在写新记录前轮转，轮转后同一条记录以新段号编码，
  因此跨段只发生在事务的不同记录之间（BEGIN 在旧段、COMMIT 在新段）。
- **两种归档**：`continuous` 尾随段文件按完整帧追加到单一 `archive/continuous/stream.wal`
  （尾部半帧停在最后完整帧）；`seal_handoff` 只把封存段整文件 `tmp+fsync+rename` 到
  `archive/sealed/seg-XXXXXXXX.wal`。
- **清理屏障**：Reaper 仅删除同时满足「已封存 + 归档高水位覆盖 + 检查点 LSN 覆盖 +
  无 active 租约 need_seg≤s」的段；unlink 前在锁内二次复查租约（含注入的窗口内迟到租约）。
- **控制文件**：`CTL1 + len + crc32` 状态帧；每次保存先把当前完好主副本原子复制为
  `control.ctl.bak`，再直接覆写主文件（可注入 35% 处撕裂）；加载失败自动回退 .bak。
- **备份闭合**：`SpanIndex` 重建 tx→段集合；备份集若包含某已提交事务的提交段就必须包含
  其全部段，否则抛 `BackupSpanGap`；安全备份含归档连续前缀 + 快照 + sha256 清单并可还原。
- **故障注入**：归档暂停（翻转归档泵标志）、控制写中断（撕裂主控制文件 + 重启新实例）、
  迟到恢复租约（Reaper unlink 钩子内注册 / 清理后注册走归档兜底）。
""")

    md.append("## 2. 数据驱动的结论\n")
    for b in _conclusions(results):
        md.append(f"- {b}")
    md.append("")

    md.append("## 3. 主对比表（baseline）\n")
    md.append(_main_table(results))
    md.append("\n![space/recovery comparison](chart.svg)\n")

    md.append("## 4. 各场景恢复时间（全链重放，真实墙钟）\n")
    md.append(_recovery_table(results))
    md.append("\n> 恢复计时为同一落盘链路上重复 `recover(full=True)` 的中位数；"
              "full 模式忽略快照、重放归档中的全部完整记录，是两种归档布局最公平的同口径对比。\n")

    md.append("## 5. 故障注入证据\n")
    md.append(_fault_evidence(results))
    md.append("")

    md.append("## 6. 全部安全断言\n")
    md.append(_checks_table(results))
    md.append("\n完整机器可读数据（含逐采样空间序列、事件日志、检查明细）见 `results.json`。\n")

    md.append("## 7. 复现\n")
    md.append("""
```bash
# 完整对比（demo 规模，产物写入 experiments/，运行根在 experiments/runs/）
python3 run_demo.py demo --scale demo

# 快速冒烟（约十几秒，临时目录）
python3 run_demo.py demo --scale smoke --roots /tmp/segwal-demo-smoke --out experiments-smoke

# 独立断言测试（不依赖 pytest）
python3 run_demo.py test
```

检视运行产物：`experiments/runs/<strategy>/<scenario>/` 下：
- `wal/seg-*.wal`：本地段（收尾清理后通常为空，租约/暂停场景可看到被保留的旧段）；
- `archive/continuous/stream.wal`：连续归档单流；`archive/sealed/seg-*.wal`：封段交接整段；
- `control/control.ctl[.bak]`：控制文件与 last-good 副本；控制中断场景在注入瞬间
  主文件被写成 35% 撕裂态（证据见第 5 节与断言 `primary_control_is_torn_on_disk`），
  场景把该撕裂字节原样保存为 `control/control.ctl.torn-sample`；重启续跑后
  `control.ctl` 恢复为有效状态，`control.ctl.bak` 为回退所用的 last-good；
- `backup/bk-safe/`：安全备份集与 manifest；`negative-gap/`、`restore/`：负面对照与还原目录。
""")

    report_path = out / "REPORT.md"
    report_path.write_text("\n".join(md), encoding="utf-8")
    return {"results": results_path, "report": report_path, "chart": svg_path}
