# segwal —— 分段事务日志数据库原型

一个零第三方依赖（Python 3.11 标准库）的原型，用来验证**分段 WAL 上的跨段事务**、
**两种归档策略的空间/恢复时间对比**，以及三类故障注入下的安全协议：

- 一个事务的 `BEGIN` 写在旧段、`COMMIT` 写在新段（段在两次写之间按字节阈值轮转）；
- 归档服务与恢复端可以看到**不同完整度**的文件（活动段前缀 / 已封存整段 / 撕裂控制文件）；
- 旧段清理必须等所有前置读者（归档水位、检查点、recovery/backup 租约）越过它；
- 新备份绝不允许拿到「有提交段、缺起始段」的事务 —— 备份集做跨段闭合校验；
- 注入**归档暂停**、**控制文件写入中断**、**迟到恢复租约**；
- 在同一确定性负载上对比 **连续归档（continuous stream）** 与
  **封段再交接（seal → handoff 整段文件）** 的真实空间占用与恢复墙钟。

运行结果见 [`experiments/REPORT.md`](experiments/REPORT.md)（由 `run_demo.py demo` 生成，
含 `results.json` 与 `chart.svg`）。

## 快速开始

```bash
python3 run_demo.py test                 # 6 组测试（含 10 个场景组合的冒烟矩阵）
python3 run_demo.py demo --scale smoke   # 快速跑一遍对比（产物 experiments-smoke/）
python3 run_demo.py demo --scale demo    # 完整对比（默认；产物 experiments/）
python3 run_demo.py demo --scale large   # 更大负载
```

也可以 `python3 -m segwal.cli demo`。测试与演示不依赖 pytest / matplotlib。

## 目录结构

```
segwal/
  framing.py   帧/记录/段头/连续流的二进制格式、CRC、半帧容忍扫描
  errors.py    异常（撕裂帧、控制损坏、控制写中断、备份跨度缺口）
  faults.py    确定性故障注入器
  control.py   控制文件：CTL 帧 + crc32 + control.ctl.bak last-good 回退
  wal.py       分段 WAL：LSN 分配、按字节轮转、重启扫描重建索引
  barrier.py   读者租约注册表 + Reaper 清理屏障（unlink 前锁内二次复查）
  engine.py    KV 事务引擎（BEGIN/PUT/DELETE/COMMIT）与快照检查点
  archive.py   ContinuousArchiver（记录级单流）/ SealHandoffArchiver（整段交接）
  recovery.py  快照+WAL 恢复 / full 全链重放，来源去重与计时
  backup.py    SpanIndex 跨段跨度、闭合校验、安全备份/还原、残缺链负面对照
  lab.py       5 个场景 × 2 策略的编排、空间采样、恢复计时
  report.py    results.json + REPORT.md + chart.svg 生成
  cli.py       命令行
tests/test_segwal.py  独立断言测试
run_demo.py           入口
experiments/          生成的报告、图表、results.json 与 runs/ 运行根目录
```

## 磁盘格式（可直接检视）

```
<root>/
  wal/seg-00000001.wal ...        # SEGWAL01 头(24B) + 若干 FRM1 帧
  data/snap-0001.json             # 检查点 KV 快照（原子 rename）
  control/control.ctl[.bak][.tmp] # CTL1 状态帧（generation/checkpoint/归档游标/租约）
  archive/continuous/stream.wal   # CA：12B 流头 + 全局有序帧序列
  archive/sealed/seg-00000001.wal # SH：与 wal 中相同的完整段文件（.tmp 原子改名）
  backup/bk-safe/{manifest.json,files/...}
  restore/  negative-gap/          # 备份还原与残缺链对照
```

帧：`FRM1 + payload_len u32 + crc32(payload) u32 + payload`；
记录 payload 头 `<QIBQ>` = `lsn u64 + seg_id u32 + rtype u8 + txid u64`，
**每条记录自描述所在段**，所以跨段事务关系可以直接从日志重建，不需要额外索引。

## 安全协议如何对应需求

1. **真实跨段更新**：`WAL.append` 在写前发现帧放不下时先 `rotate()`（封存旧段、
   fsync、建新高段），再用新段号编码同一条记录。场景中还有一个在事务中途显式
   强制轮转的命名事务 `forced-span-a/b`，断言其 BEGIN 段与 COMMIT 段不同、
   两条半写在三种恢复路径上都完整。
2. **不同完整度视图**：CA 归档器尾随活动段，只消费完整帧，尾部半帧停在最后完整帧；
   SH 归档器只交接 `sealed=True` 的段；恢复端合并本地 WAL 与归档并按 LSN 去重。
3. **旧段清理屏障**：`Reaper.plan()` 的四个必要条件（封存 / 归档高水位 /
   检查点 LSN / 无 active 租约），`run()` 在每个段 unlink 前于 `LeaseRegistry.lock`
   内再次检查；`late_lease` 场景用 `before_unlink` 钩子在检查窗口内注册迟到租约，
   验证 `pinned-late` 跳过；若租约真的在清理后才到，恢复端从只增不删的归档链取回
   （场景给出 `archive_stream_records` / `archive_segments` 来源计数）。
4. **备份不拿半事务**：`SpanIndex.validate_segment_set` 规定「提交段在备份集中 ⇒
   事务涉及的全部段都在」。`backup_closure` 场景中安全备份通过校验并成功还原；
   人为构造的缺起始段集合抛 `BackupSpanGap`，把该残缺链喂给恢复端后
   `forced-span-a`（前半段写）确实丢失 —— 证明闸门拦的是真实风险。
5. **故障注入**：
   - 归档暂停：翻转 `Archiver.paused` 若干批次，采样本地积压峰值，恢复后一次追赶；
   - 控制写中断：`FaultInjector.control_torn_next` 让 `ControlStore.save` 在写入
     35% 后抛 `ControlWriteInterrupted`，主文件撕裂；场景在重启覆写前把撕裂字节
     原样保存为 `control/control.ctl.torn-sample`；随后关闭句柄、新建
     `Database` 模拟重启，`load_ex` 回退 `control.ctl.bak`（旧快照 + 追加重放）；
   - 迟到恢复租约：见第 3 点。

## 对比方法与指标

两个策略跑**完全相同的场景脚本**（同规模、同种子族、同批次节奏），差异只在归档器：

- **空间**：每个批次在 `after_ops / after_archive / after_reap` 三个相位递归统计
  `wal/`、`archive/`、`control/`、`backup/` 字节；报告给出期末、峰值、
  空间-时间积分（bytes·tick）、WAL 与归档双驻留积分、文件数。
- **恢复时间**：场景收尾后对落盘归档链重复 `recover(full=True)`
  （忽略快照、重放全部完整记录 —— 两种布局最公平的同口径），报告中位数/最小/均值，
  并附逻辑工作量（记录数、打开段数、读取字节、跨段事务数）。
- **正确性**：负载生成时维护独立于数据库的 oracle KV；每个场景断言全链重放、
  快照恢复、（备份场景）备份还原三方都等于 oracle。

> 注意：本仓库所在 `/workspace` 是 9p/DrvFs 挂载，大量小文件 `open` 的延迟远高于
> 原生文件系统，因此 SH「多段文件逐个打开」的恢复耗时劣势在本机被放大
> （demo 规模下 CA 约几十 ms、SH 约数百 ms）；`results.json` 同时记录了
> 记录数/段数/字节等逻辑计数，在 tmpfs/ext4 上重跑可得到更接近生产的墙钟比例。

## 测试

`python3 run_demo.py test`（或 `python3 tests/test_segwal.py`）覆盖：

- 记录头字段顺序回归（txid > 255）、帧 CRC 与尾部半帧容忍；
- 控制文件撕裂 → `.bak` 回退；
- 跨段事务恢复、未提交事务丢弃、SpanIndex 闭合校验；
- 租约屏障阻止/放行清理；
- 5 场景 × 2 策略冒烟矩阵全部断言通过。

## 设计边界（原型刻意简化）

单进程单写者、KV 为字符串字典、无 undo/多版本、租约 TTL 用逻辑步骤而非真实时钟、
归档只增不删（归档保留策略未建模）、故障为进程内确定性注入而非真实杀进程。
这些边界不影响上述协议与度量结论；代码结构按真实组件边界拆分，便于替换为
多进程/真实崩溃/网络归档实现。
