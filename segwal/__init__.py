"""segwal —— 分段事务日志数据库原型（标准库实现）。

模块划分：
  framing   帧/记录/段文件/连续流的二进制编解码与容错扫描
  errors    领域异常
  faults    故障注入器（控制文件写中断等）
  control   控制文件（校验和 + 上一份完好副本回退）
  wal       分段 WAL 写入器（按字节阈值跨段轮转）
  barrier   读者租约注册表 + 旧段清理屏障（reaper）
  engine    KV 事务引擎（事务记录可横跨两个段）
  archive   两种归档策略：连续归档 / 封段再交接
  recovery  重放恢复（快照 + WAL，或全链重放）
  backup    备份集与跨段事务闭合校验
  lab       确定性场景编排与空间/恢复时间测量
  report    results.json + REPORT.md + SVG 对比图
"""

__version__ = "0.1.0"
