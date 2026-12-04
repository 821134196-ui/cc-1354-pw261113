"""确定性故障注入器。

场景脚本通过标志位/计数器触发故障，所有注入都在进程内、可复现：

* ``control_torn_next`` —— 下一次控制文件直接写入在中途截断并抛
  ``ControlWriteInterrupted``，留下撕裂的 ``control.ctl``；
* 归档暂停由场景直接翻转 ``Archiver.paused``；
* 迟到租约由场景在 Reaper 的 unlink 钩子中注册。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


@dataclass
class FaultInjector:
    control_torn_next: bool = False
    control_interrupts: int = 0
    archive_pauses: int = 0
    lease_races: int = 0
    log: List[Dict[str, Any]] = field(default_factory=list)

    def trigger_control_torn(self) -> None:
        self.control_torn_next = True
        self.record("control_torn_armed")

    def consume_control_torn(self) -> bool:
        if self.control_torn_next:
            self.control_torn_next = False
            self.control_interrupts += 1
            self.record("control_write_interrupted")
            return True
        return False

    def record(self, kind: str, **detail: Any) -> None:
        entry = {"kind": kind}
        entry.update(detail)
        self.log.append(entry)
