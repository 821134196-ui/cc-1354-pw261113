# Segwal 分段事务日志原型 — 对比实验报告

- 生成时间（UTC）：2026-12-04T20:45:17.729633+00:00
- 运行环境：Python 3.11.2 / Linux-6.6.87.2-microsoft-standard-WSL2-x86_64-with-glibc2.36
- 负载规模：`demo` — 480 事务 × 8 写，段阈值 2048 B，恢复计时 7 次取中位数
- 运行根目录：`/workspace/experiments/runs`（可直接检查各策略/场景下 wal/、archive/、control/、backup/ 的不同完整度文件）
- 总判定：**all_ok = True**，总耗时 91.1 s

## 1. 实现要点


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

## 2. 数据驱动的结论

- **正确性总判**：10 个 场景×策略 组合共 80 项断言全部通过（results.all_ok=True）；每条负载的独立 oracle KV 在全链重放、快照恢复、备份还原三条路径上均一致。
- **真实跨段更新**：baseline 中连续归档有 100 个、封段交接有 100 个提交事务横跨段边界；命名事务 forced-span（txid=481）在事务中途强制轮转，BEGIN+前半写在段 13、COMMIT+后半写在段 14，两种归档下恢复都完整保留。
- **恢复时间**：baseline 全链重放中位耗时 CA=25.191 ms、SH=729.143 ms，SH 约为 CA 的 28.94×；根因是 SH 要逐个打开 122 个段文件并校验段头，CA 只顺序读 1 个连续流（逻辑记录数相同：CA 4804 / SH 4804 条）。各故障场景的同口径数字见下表。
- **空间（期末稳态）**：CA 管道占用 236.4 KiB、SH 239.2 KiB（CA 相对 SH -1.2%）；差异来自 SH 每个段文件都有 24B 段头与独立文件元数据（期末归档文件 122 个 vs CA 1 个流文件），而记录载荷本身完全相同。
- **空间（过程峰值/驻留）**：峰值管道 CA=261.4 KiB、SH=262.9 KiB（-0.6%）；双驻留积分 CA=0.23 MiB·tick、SH=0.23 MiB·tick。CA 在写入时就把活动段记录持续流入归档（活动段字节天然双份），SH 只在封段后整段拷贝、交接窗口内短暂双份、清理屏障通过后本地段即删除——两种策略的长期留存字节相同，差别在双份驻留的时间分布与文件数。
- **安全机制经故障验证**：归档暂停期间 Reaper 被归档高水位挡下、旧段不删，恢复后一次性追赶且无数据丢失；控制文件撕裂后加载器回退 control.ctl.bak，用旧快照+追加重放得到一致状态；迟到租约要么在 unlink 复查窗口内钉住段（pinned-late），要么在清理后由恢复端从归档链取回；缺前半段的备份集被 SpanIndex 闭合校验拒绝，而安全备份还原出完整跨段事务。
- **权衡**：连续归档 = 单流、文件少、恢复顺序扫描快、归档延迟低，但归档端读到的是可前缀截断的活动流（依赖帧 CRC/长度截断语义），且活动段持续双驻留；封段再交接 = 归档产物永远是完整不可变段、交接边界清晰、校验/搬运简单，代价是段文件多、恢复要开多文件、封段到交接存在延迟窗口。两者共享同一套租约屏障与闭合校验，因此在本原型注入的三类故障下正确性等价，差异主要落在可测量的空间驻留分布与恢复墙钟上。

## 3. 主对比表（baseline）

| 指标（baseline 同负载同种子族） | 连续归档 CA | 封段交接 SH | CA 相对 SH |
|---|---:|---:|---:|
| 期末管道占用（WAL+归档） | 236.4 KiB | 239.2 KiB | -1.2% |
|   其中本地 WAL | 0 B | 0 B | – |
|   其中归档 | 236.4 KiB | 239.2 KiB | -1.2% |
| 峰值管道占用 | 261.4 KiB | 262.9 KiB | -0.6% |
| 空间-时间积分 | 4.32 MiB·tick | 4.35 MiB·tick | -0.6% |
| 双驻留峰值（同段同时在 WAL 与归档） | 24.1 KiB | 24.1 KiB | +0.0% |
| 双驻留积分 | 0.23 MiB·tick | 0.23 MiB·tick | +0.0% |
| 期末归档文件数 | 1 个 | 122 个 | -99.2% |
| 恢复中位耗时（全链重放） | 25.191 ms | 729.143 ms | -96.5% |
| 恢复最小耗时 | 23.716 ms | 707.575 ms | -96.6% |
| 恢复平均耗时 | 24.868 ms | 748.935 ms | -96.7% |
| 重放记录数 | 4804 条 | 4804 条 | +0.0% |
| 打开段文件数（SH）/ 流读取 | 0 个 | 122 个 | -100.0% |
| 恢复读取字节 | 236.4 KiB | 239.2 KiB | -1.2% |
| 跨段提交事务数 | 100 个 | 100 个 | +0.0% |

![space/recovery comparison](chart.svg)

## 4. 各场景恢复时间（全链重放，真实墙钟）

| 场景 | CA 中位 ms | CA min | CA 记录/段 | SH 中位 ms | SH min | SH 记录/段 | 中位差 CA−SH |
|---|---:|---:|---|---:|---:|---|---:|
| 基线 | 25.191 | 23.716 | 4804 条 / 流 4804 | 729.143 | 707.575 | 4804 条 / 122 段 | -703.95 ms |
| 归档暂停 | 26.326 | 24.699 | 4800 条 / 流 4800 | 841.107 | 759.802 | 4800 条 / 121 段 | -814.78 ms |
| 控制中断 | 29.502 | 27.554 | 4800 条 / 流 4800 | 736.935 | 703.109 | 4800 条 / 121 段 | -707.43 ms |
| 迟到租约 | 21.94 | 19.49 | 576 条 / 流 576 | 257.0 | 244.441 | 576 条 / 40 段 | -235.06 ms |
| 备份闭合 | 24.778 | 21.561 | 3364 条 / 流 3364 | 553.872 | 506.284 | 3364 条 / 86 段 | -529.09 ms |

> 恢复计时为同一落盘链路上重复 `recover(full=True)` 的中位数；full 模式忽略快照、重放归档中的全部完整记录，是两种归档布局最公平的同口径对比。

## 5. 故障注入证据

### 归档暂停（archive_pause）
- **连续归档**：暂停批次 [2, 3, 4]，暂停期泵跳过 3 个周期；本地 WAL 从 547 B 积压到峰值 71.8 KiB；恢复后追赶：追加流帧 1920 / 交接段 0 / 归档写入 94.0 KiB，归档高水位到段 72。
- **封段再交接**：暂停批次 [2, 3, 4]，暂停期泵跳过 3 个周期；本地 WAL 从 547 B 积压到峰值 71.8 KiB；恢复后追赶：追加流帧 0 / 交接段 48 / 归档写入 95.1 KiB，归档高水位到段 72。

### 控制文件写入中断（control_interrupt）
- **连续归档**：注入撕裂写入 521/1491 B，主文件撕裂=True，last-good .bak generation=10；重启后控制来源=bak，使用快照 snap-0003 并追加重放 None 条，重启恢复耗时 41.062 ms，恢复 KV 与中断前 oracle 一致=True。
- **封段再交接**：注入撕裂写入 520/1488 B，主文件撕裂=True，last-good .bak generation=10；重启后控制来源=bak，使用快照 snap-0003 并追加重放 None 条，重启恢复耗时 180.153 ms，恢复 KV 与中断前 oracle 一致=True。

### 迟到恢复租约（late_lease）
- **连续归档**：负载产生 40 个段；前置租约 need_seg=1 时首次清理删除 0 段；在 unlink 窗口内迟到租约（首个候选段 1）触发 pinned-late 跳过 39 条；读者越过并释放后删除 39 段、释放 28.5 KiB；清理后注册的迟到读者走归档兜底：本地记录 3、归档流记录 573、归档段 0 个 / 记录 0，KV 与 oracle 一致。
- **封段再交接**：负载产生 40 个段；前置租约 need_seg=1 时首次清理删除 0 段；在 unlink 窗口内迟到租约（首个候选段 1）触发 pinned-late 跳过 39 条；读者越过并释放后删除 39 段、释放 28.5 KiB；清理后注册的迟到读者走归档兜底：本地记录 3、归档流记录 0、归档段 39 个 / 记录 573，KV 与 oracle 一致。

### 新备份与跨段事务闭合（backup_closure）
- **连续归档**：安全备份 bk-safe 包含段 1..86，备份体 168.4 KiB，清单记录跨段事务 70 个；还原后 KV 与 oracle 一致；缺起始段的备份集被闭合校验拒绝：`backup span gap for tx=481: begin_seg=12 commit_seg=14 missing=[12]`；残缺链全量重放后前半段写 `forced-span-a` 的值为 None（应为 'VALUE-FIRST-HALF'），证明缺口确实会丢前半段、而闸门拦截了它。
- **封段再交接**：安全备份 bk-safe 包含段 1..86，备份体 170.4 KiB，清单记录跨段事务 70 个；还原后 KV 与 oracle 一致；缺起始段的备份集被闭合校验拒绝：`backup span gap for tx=481: begin_seg=12 commit_seg=14 missing=[12]`；残缺链全量重放后前半段写 `forced-span-a` 的值为 None（应为 'VALUE-FIRST-HALF'），证明缺口确实会丢前半段、而闸门拦截了它。

## 6. 全部安全断言

| 场景 | 策略 | 检查通过 | 关键检查明细 |
|---|---|---|---|
| 基线 | 连续归档 | 6/6 | ✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present；✅forced_span_values_preserved；✅cross_segment_transactions_actually_occurred；✅named_forced_tx_spans_two_segments |
| 基线 | 封段再交接 | 6/6 | ✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present；✅forced_span_values_preserved；✅cross_segment_transactions_actually_occurred；✅named_forced_tx_spans_two_segments |
| 归档暂停 | 连续归档 | 7/7 | ✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present；✅archive_pause_was_observed；✅local_backlog_grew_during_pause；✅catchup_after_resume_transferred_backlog；✅cleanup_blocked_by_archive_horizon_during_pause |
| 归档暂停 | 封段再交接 | 7/7 | ✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present；✅archive_pause_was_observed；✅local_backlog_grew_during_pause；✅catchup_after_resume_transferred_backlog；✅cleanup_blocked_by_archive_horizon_during_pause |
| 控制中断 | 连续归档 | 9/9 | ✅control_write_interrupt_injected；✅primary_control_is_torn_on_disk；✅torn_control_sample_preserved；✅last_good_bak_is_valid；✅restart_loads_bak_control；✅recovery_after_control_fallback_matches_oracle；✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present |
| 控制中断 | 封段再交接 | 9/9 | ✅control_write_interrupt_injected；✅primary_control_is_torn_on_disk；✅torn_control_sample_preserved；✅last_good_bak_is_valid；✅restart_loads_bak_control；✅recovery_after_control_fallback_matches_oracle；✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present |
| 迟到租约 | 连续归档 | 9/9 | ✅preceding_lease_blocks_all_cleanup；✅late_lease_in_reap_window_pins_segment；✅pinned_old_segment_remains_on_local_disk；✅recovery_while_lease_held_matches_oracle；✅cleanup_proceeds_after_readers_cross；✅post_cleanup_late_reader_served_from_archive；✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present |
| 迟到租约 | 封段再交接 | 9/9 | ✅preceding_lease_blocks_all_cleanup；✅late_lease_in_reap_window_pins_segment；✅pinned_old_segment_remains_on_local_disk；✅recovery_while_lease_held_matches_oracle；✅cleanup_proceeds_after_readers_cross；✅post_cleanup_late_reader_served_from_archive；✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present |
| 备份闭合 | 连续归档 | 9/9 | ✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present；✅forced_span_values_preserved；✅safe_backup_manifest_closure_ok；✅safe_backup_restore_matches_oracle；✅restored_cross_segment_forced_writes；✅gap_backup_set_rejected；✅naive_gap_chain_actually_loses_first_half |
| 备份闭合 | 封段再交接 | 9/9 | ✅full_chain_replay_matches_oracle；✅snapshot_recovery_matches_oracle；✅cross_segment_transactions_present；✅forced_span_values_preserved；✅safe_backup_manifest_closure_ok；✅safe_backup_restore_matches_oracle；✅restored_cross_segment_forced_writes；✅gap_backup_set_rejected；✅naive_gap_chain_actually_loses_first_half |

完整机器可读数据（含逐采样空间序列、事件日志、检查明细）见 `results.json`。

## 7. 复现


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
