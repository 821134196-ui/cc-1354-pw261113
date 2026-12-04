"""原型中所有可被场景/测试断言的领域异常。"""


class SegWalError(Exception):
    """所有 segwal 异常的基类。"""


class TruncatedFrame(SegWalError):
    """读到了半帧（写入中断 / 活动段尾部并发可见）。"""

    def __init__(self, message: str, *, need: int = 0, got: int = 0):
        super().__init__(message)
        self.need = need
        self.got = got


class CorruptFrame(SegWalError):
    """帧魔数或 CRC 校验失败。"""


class ControlCorrupt(SegWalError):
    """控制文件无法通过校验（撕裂写 / 截断 / CRC 错）。"""


class ControlWriteInterrupted(SegWalError):
    """模拟控制文件直接写入过程中被中断，留下撕裂文件。"""

    def __init__(self, path: str, bytes_written: int, expected: int):
        super().__init__(
            f"control write interrupted at {path}: "
            f"{bytes_written}/{expected} bytes persisted"
        )
        self.path = path
        self.bytes_written = bytes_written
        self.expected = expected


class BackupIncomplete(SegWalError):
    """备份集不满足日志链完整性要求。"""


class BackupSpanGap(BackupIncomplete):
    """备份集包含某事务的提交段，却缺少其起始段（前半段丢失）。"""

    def __init__(self, txid: int, begin_seg: int, commit_seg: int, missing_segments):
        self.txid = txid
        self.begin_seg = begin_seg
        self.commit_seg = commit_seg
        self.missing_segments = sorted(missing_segments)
        super().__init__(
            f"backup span gap for tx={txid}: begin_seg={begin_seg} "
            f"commit_seg={commit_seg} missing={self.missing_segments}"
        )
