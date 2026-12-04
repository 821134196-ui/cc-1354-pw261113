"""控制文件：校验和自描述状态 + 上一份完好副本（last-good backup）。

写入协议（模拟真实控制文件的崩溃安全需求）
------------------------------------------
1. 状态序列化為 canonical JSON，外加 ``CTL1 + len + crc32`` 帧；
2. 若当前 ``control.ctl`` 完好，先原子地（tmp + fsync + rename）
   复制到 ``control.ctl.bak`` —— 因此 ``.bak`` 永远是上一份成功落盘的状态；
3. 然后**直接覆写** ``control.ctl``（这是注入“写入中断”的位置）：
   故障时只写入前 35% 字节并抛出 ``ControlWriteInterrupted``，
   主文件成为撕裂文件；
4. 重新打开时 ``load_ex`` 依次尝试主文件、``.bak``，校验失败即回退，
   并在返回信息中注明实际使用的副本（``primary`` / ``bak`` / ``fresh``）。

正常路径下主文件写入也是“整帧一次 write + flush + fsync”，
对本地文件系统而言单次 write 通常原子，但原型刻意保留可被注入的
直接覆写路径，以演示撕裂检测与回退。
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from .errors import ControlCorrupt, ControlWriteInterrupted
from .faults import FaultInjector

CTL_MAGIC = b"CTL1"
CTL_HDR = struct.Struct("<4sII")  # magic, payload_len, crc


def fresh_state() -> Dict[str, Any]:
    return {
        "format": "segwal-control/1",
        "generation": 0,
        "checkpoint": None,          # {id, lsn, file, step}
        "archive": {                 # 归档游标 / 完整段高水位
            "mode": None,
            "through_seg": 0,
            "cursor_seg": 1,
            "cursor_off": 0,
            "stream_lsn": 0,
            "paused": False,
        },
        "readers": [],               # 租约/读者屏障
        "backups": [],               # 备份集记录
        "reaped": [],                # 清理审计日志（只增）
        "notes": [],
    }


class ControlStore:
    def __init__(self, path: os.PathLike | str, faults: Optional[FaultInjector] = None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.bak = self.path.with_name(self.path.name + ".bak")
        self.tmp = self.path.with_name(self.path.name + ".tmp")
        self.faults = faults

    # ---- 编解码 -----------------------------------------------------------
    def encode(self, state: Dict[str, Any]) -> bytes:
        payload = json.dumps(
            state, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        return CTL_HDR.pack(CTL_MAGIC, len(payload), crc) + payload

    def decode(self, data: bytes) -> Dict[str, Any]:
        if len(data) < CTL_HDR.size or data[:4] != CTL_MAGIC:
            raise ControlCorrupt("bad control magic or short file")
        _magic, plen, crc = CTL_HDR.unpack_from(data, 0)
        if len(data) < CTL_HDR.size + plen:
            raise ControlCorrupt("control payload truncated")
        payload = data[CTL_HDR.size:CTL_HDR.size + plen]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            raise ControlCorrupt("control crc mismatch")
        try:
            return json.loads(payload.decode("utf-8"))
        except json.JSONDecodeError as e:
            raise ControlCorrupt(f"control json invalid: {e}") from e

    def read_valid(self, p: Path) -> Dict[str, Any]:
        return self.decode(p.read_bytes())

    # ---- 读取 / 回退 ------------------------------------------------------
    def load_ex(self) -> Tuple[Optional[Dict[str, Any]], Dict[str, str]]:
        """返回 (state 或 None, {source, detail})。主副本损坏则回退 .bak。"""
        errors = []
        for source, p in (("primary", self.path), ("bak", self.bak)):
            if not p.exists():
                continue
            try:
                state = self.read_valid(p)
                if source == "bak":
                    return state, {"source": "bak", "path": str(p),
                                   "note": "primary control unreadable; last-good copy used"}
                return state, {"source": "primary", "path": str(p)}
            except (ControlCorrupt, OSError) as e:
                errors.append(f"{source}: {e}")
        if errors:
            return None, {"source": "fresh", "errors": " | ".join(errors)}
        return None, {"source": "fresh"}

    def load(self) -> Dict[str, Any]:
        state, _info = self.load_ex()
        return state or fresh_state()

    def primary_is_torn(self) -> bool:
        """主文件存在但校验失败（故障注入后的可观测状态）。"""
        if not self.path.exists():
            return False
        try:
            self.read_valid(self.path)
            return False
        except ControlCorrupt:
            return True

    # ---- 写入 -------------------------------------------------------------
    def _atomic_replace(self, p: Path, data: bytes) -> None:
        tmp = p.with_name(p.name + ".tmp")
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, p)
        try:
            dfd = os.open(str(p.parent), os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    def save(self, state: Dict[str, Any]) -> int:
        """持久化状态，返回新的 generation。可能抛 ControlWriteInterrupted。"""
        state["generation"] = int(state.get("generation", 0)) + 1
        data = self.encode(state)

        # 1) 把当前完好主副本保存为 last-good .bak（原子替换）。
        if self.path.exists():
            try:
                current = self.read_valid(self.path)
                self._atomic_replace(self.bak, self.encode(current))
            except ControlCorrupt:
                # 主文件已经损坏：保留现有 .bak，不覆盖。
                pass

        # 2) 直接覆写主文件 —— 注入点。
        interrupted = bool(self.faults and self.faults.consume_control_torn())
        if interrupted:
            cut = max(CTL_HDR.size + 8, int(len(data) * 0.35))
            with open(self.path, "wb") as f:
                f.write(data[:cut])
                f.flush()
            raise ControlWriteInterrupted(str(self.path), cut, len(data))

        with open(self.path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        return int(state["generation"])
