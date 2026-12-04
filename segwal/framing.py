"""二进制帧 / 记录 / 段文件 / 连续归档流的编解码。

磁盘布局
--------
段文件 ``wal/seg-XXXXXXXX.wal``::

    [SEG_HDR 24B][FRAME ...][FRAME ...]

    SEG_HDR = magic b'SEGWAL01'(8) + seg_id u32 + created_lsn u64 + hdr_crc u32
    hdr_crc = crc32(pack('<8sIQ', magic, seg_id, created_lsn))

帧（frame）::

    [FRAME_HDR 12B = b'FRM1' + payload_len u32 + payload_crc32 u32][payload]

记录 payload（自描述，携带所在段号，便于跨段事务分析）::

    [REC_HDR 21B = lsn u64 + seg_id u32 + rtype u8 + txid u64][body]

连续归档流 ``archive/continuous/stream.wal`` 是去掉段头后的帧序列，
仅在最前面加 12B 的 STREAM_HDR（magic + version）。

所有多字节整数均为小端；帧自带长度与 CRC，读取方在尾部遇到半帧时
可以安全停在最后一个完整帧（这正是“归档/恢复端看到不同完整度文件”
的底层支撑）。
"""

from __future__ import annotations

import os
import re
import struct
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, List, Optional, Tuple

from .errors import CorruptFrame, TruncatedFrame

# ---- 记录类型 -------------------------------------------------------------
BEGIN = 1
PUT = 2
DELETE = 3
COMMIT = 4
ABORT = 5
CHECKPOINT = 6

RTYPE_NAMES = {
    BEGIN: "BEGIN",
    PUT: "PUT",
    DELETE: "DELETE",
    COMMIT: "COMMIT",
    ABORT: "ABORT",
    CHECKPOINT: "CHECKPOINT",
}

# ---- 结构 ---------------------------------------------------------------
FRAME_MAGIC = b"FRM1"
FRAME_HDR = struct.Struct("<4sII")          # 12
FRAME_HDR_SIZE = FRAME_HDR.size

REC_HDR = struct.Struct("<QIBQ")             # lsn Q + seg_id I + rtype B + txid Q = 21
REC_HDR_SIZE = REC_HDR.size

SEG_MAGIC = b"SEGWAL01"
SEG_HDR = struct.Struct("<8sIQI")            # 8+4+8+4 = 24
SEG_HDR_SIZE = SEG_HDR.size
_SEG_HDR_BODY = struct.Struct("<8sIQ")       # 16，参与头 CRC

STREAM_MAGIC = b"STRM1\x00\x00\x00"          # 8
STREAM_HDR = struct.Struct("<8sI")           # 12
STREAM_HDR_SIZE = STREAM_HDR.size
STREAM_VERSION = 1

_SEG_NAME_RE = re.compile(r"^seg-(\d{8})\.wal$")


@dataclass
class Record:
    lsn: int
    seg_id: int
    rtype: int
    txid: int
    body: bytes = field(default=b"")

    @property
    def rtype_name(self) -> str:
        return RTYPE_NAMES.get(self.rtype, f"RTYPE_{self.rtype}")


# ---- 命名 / 目录工具 -------------------------------------------------------
def seg_name(seg_id: int) -> str:
    return f"seg-{seg_id:08d}.wal"


def seg_id_from_name(name: str) -> Optional[int]:
    m = _SEG_NAME_RE.match(name)
    return int(m.group(1)) if m else None


def list_segment_paths(wal_dir: os.PathLike | str) -> List[Path]:
    d = Path(wal_dir)
    if not d.exists():
        return []
    out = []
    for p in d.glob("seg-*.wal"):
        sid = seg_id_from_name(p.name)
        if sid is not None:
            out.append((sid, p))
    out.sort(key=lambda x: x[0])
    return [p for _, p in out]


def dir_size(path: os.PathLike | str) -> int:
    """递归统计目录下所有普通文件的字节数（含 .tmp 等暂存文件）。"""
    p = Path(path)
    if not p.exists():
        return 0
    total = 0
    for root, _dirs, files in os.walk(p):
        for f in files:
            try:
                total += (Path(root) / f).stat().st_size
            except OSError:
                pass
    return total


def fsync_dir(path: os.PathLike | str) -> None:
    """目录 fsync，保证 rename/unlink 落盘（原型中尽力而为）。"""
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


# ---- KV body 编解码 --------------------------------------------------------
def encode_kv_body(key: str | bytes, value: Optional[str | bytes]) -> bytes:
    kb = key.encode("utf-8") if isinstance(key, str) else bytes(key)
    if len(kb) > 0xFFFF:
        raise ValueError("key too long for u16 prefix")
    if value is None:  # DELETE
        return struct.pack("<H", len(kb)) + kb
    vb = value.encode("utf-8") if isinstance(value, str) else bytes(value)
    if len(vb) > 0xFFFFFFFF:
        raise ValueError("value too long")
    return struct.pack("<H", len(kb)) + kb + struct.pack("<I", len(vb)) + vb


def decode_kv_body(body: bytes, rtype: int) -> Tuple[str, Optional[str]]:
    off = 0
    (kl,) = struct.unpack_from("<H", body, off)
    off += 2
    key = body[off:off + kl].decode("utf-8")
    off += kl
    if rtype == DELETE:
        return key, None
    (vl,) = struct.unpack_from("<I", body, off)
    off += 4
    val = body[off:off + vl].decode("utf-8")
    return key, val


# ---- 记录 / 帧编解码 ------------------------------------------------------
def encode_record_payload(rec: Record) -> bytes:
    return REC_HDR.pack(rec.lsn, rec.seg_id, rec.rtype, rec.txid) + rec.body


def parse_record_payload(payload: bytes) -> Record:
    lsn, seg_id, rtype, txid = REC_HDR.unpack_from(payload, 0)
    return Record(lsn=lsn, seg_id=seg_id, rtype=rtype, txid=txid,
                  body=payload[REC_HDR_SIZE:])


def encode_frame(rec: Record) -> bytes:
    payload = encode_record_payload(rec)
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return FRAME_HDR.pack(FRAME_MAGIC, len(payload), crc) + payload


def read_frame_raw(fh) -> Optional[bytes]:
    """从文件对象读取一个完整帧的原始字节；干净 EOF 返回 None。

    尾部半帧抛 TruncatedFrame；魔数/CRC 错抛 CorruptFrame。
    """
    hdr = fh.read(FRAME_HDR_SIZE)
    if not hdr:
        return None
    if len(hdr) < FRAME_HDR_SIZE:
        raise TruncatedFrame("short frame header", need=FRAME_HDR_SIZE, got=len(hdr))
    magic, plen, crc = FRAME_HDR.unpack(hdr)
    if magic != FRAME_MAGIC:
        raise CorruptFrame(f"bad frame magic {magic!r}")
    if plen > 64 * 1024 * 1024:
        raise CorruptFrame(f"implausible payload length {plen}")
    payload = fh.read(plen)
    if len(payload) < plen:
        raise TruncatedFrame("truncated frame payload", need=plen, got=len(payload))
    if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
        raise CorruptFrame("frame payload crc mismatch")
    return hdr + payload


def read_record(fh) -> Optional[Record]:
    raw = read_frame_raw(fh)
    if raw is None:
        return None
    payload = raw[FRAME_HDR_SIZE:]
    return parse_record_payload(payload)


@dataclass
class SegmentScan:
    path: Path
    seg_id: int
    created_lsn: int
    records: List[Record] = field(default_factory=list)
    size: int = 0
    good_bytes: int = 0          # 最后一个完整帧结束的绝对偏移
    truncated: bool = False      # 尾部存在半帧
    corrupt: bool = False        # 遇到 CRC/魔数错误
    header_ok: bool = True


def read_segment_header(fh) -> Tuple[int, int]:
    hb = fh.read(SEG_HDR_SIZE)
    if len(hb) < SEG_HDR_SIZE:
        raise CorruptFrame("segment header too short")
    magic, seg_id, created_lsn, hcrc = SEG_HDR.unpack(hb)
    if magic != SEG_MAGIC:
        raise CorruptFrame(f"bad segment magic {magic!r}")
    expect = zlib.crc32(_SEG_HDR_BODY.pack(SEG_MAGIC, seg_id, created_lsn)) & 0xFFFFFFFF
    if hcrc != expect:
        raise CorruptFrame("segment header crc mismatch")
    return seg_id, created_lsn


def write_segment_header(fh, seg_id: int, created_lsn: int) -> None:
    hcrc = zlib.crc32(_SEG_HDR_BODY.pack(SEG_MAGIC, seg_id, created_lsn)) & 0xFFFFFFFF
    fh.write(SEG_HDR.pack(SEG_MAGIC, seg_id, created_lsn, hcrc))


def scan_segment_file(path: os.PathLike | str) -> SegmentScan:
    p = Path(path)
    scan = SegmentScan(path=p, seg_id=seg_id_from_name(p.name) or -1,
                       created_lsn=0, size=p.stat().st_size)
    with open(p, "rb") as fh:
        try:
            scan.seg_id, scan.created_lsn = read_segment_header(fh)
        except CorruptFrame:
            scan.header_ok = False
            scan.corrupt = True
            scan.good_bytes = 0
            return scan
        scan.good_bytes = fh.tell()
        while True:
            try:
                raw = read_frame_raw(fh)
            except TruncatedFrame:
                scan.truncated = True
                break
            except CorruptFrame:
                scan.corrupt = True
                break
            if raw is None:
                break
            scan.records.append(parse_record_payload(raw[FRAME_HDR_SIZE:]))
            scan.good_bytes = fh.tell()
    return scan


def iter_raw_frames(data: bytes, start: int = 0) -> Iterator[Tuple[bytes, Record]]:
    """遍历一段字节中的帧，产出 (原始帧字节, Record)；尾部半帧停止。"""
    off = start
    n = len(data)
    while off + FRAME_HDR_SIZE <= n:
        magic, plen, crc = FRAME_HDR.unpack_from(data, off)
        if magic != FRAME_MAGIC:
            raise CorruptFrame(f"bad frame magic at {off}")
        end = off + FRAME_HDR_SIZE + plen
        if end > n:
            break  # 半帧
        payload = data[off + FRAME_HDR_SIZE:end]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            raise CorruptFrame(f"crc mismatch at {off}")
        rec = parse_record_payload(payload)
        yield data[off:end], rec
        off = end


def scan_stream_file(path: os.PathLike | str) -> List[Record]:
    """扫描连续归档流（跳过 STREAM_HDR），返回其中全部完整记录。"""
    data = Path(path).read_bytes()
    start = 0
    if len(data) >= STREAM_HDR_SIZE and data[:8] == STREAM_MAGIC:
        start = STREAM_HDR_SIZE
    return [rec for _raw, rec in iter_raw_frames(data, start)]
