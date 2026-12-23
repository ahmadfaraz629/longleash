"""
Read-only, dependency-free readers for the bits of Chromium storage that the
Claude desktop app uses to cache claude.ai data on disk:

  * LevelDB tables (.ldb) and write-ahead logs (.log)    -> raw key/value records
  * Snappy (raw block format)                             -> decompression
  * V8 / Blink structured-clone values                    -> Python objects
  * IndexedDB value envelopes (incl. snappy-compressed and blob-backed values)
  * Chromium "simple cache" HTTP entries                  -> URL + body

Nothing here writes to disk or talks to the network. Files are read while the
app may be writing them, so every reader tolerates truncated or partial data.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Optional

# ------------------------------------------------------------------ varints ---


def _varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = shift = 0
    while True:
        if pos >= len(buf):
            raise ValueError("truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not b & 0x80:
            return result, pos
        shift += 7
        if shift > 70:
            raise ValueError("varint too long")


# ------------------------------------------------------------------- snappy ---


def snappy_decompress(buf: bytes) -> bytes:
    """Decompress a raw (unframed) snappy block."""
    n, pos = _varint(buf, 0)
    out = bytearray()
    ln = len(buf)
    while pos < ln:
        tag = buf[pos]
        pos += 1
        kind = tag & 3
        if kind == 0:  # literal
            size = tag >> 2
            if size >= 60:
                extra = size - 59
                size = int.from_bytes(buf[pos:pos + extra], "little")
                pos += extra
            size += 1
            out += buf[pos:pos + size]
            pos += size
            continue
        if kind == 1:
            size = ((tag >> 2) & 7) + 4
            offset = ((tag >> 5) << 8) | buf[pos]
            pos += 1
        elif kind == 2:
            size = (tag >> 2) + 1
            offset = int.from_bytes(buf[pos:pos + 2], "little")
            pos += 2
        else:
            size = (tag >> 2) + 1
            offset = int.from_bytes(buf[pos:pos + 4], "little")
            pos += 4
        if offset == 0 or offset > len(out):
            raise ValueError("bad snappy offset")
        start = len(out) - offset
        if size <= offset:
            out += out[start:start + size]
        else:  # overlapping copy
            for i in range(size):
                out.append(out[start + i])
    if len(out) != n:
        raise ValueError("snappy length mismatch")
    return bytes(out)


# ------------------------------------------------------------------ leveldb ---


@dataclass
class Record:
    key: bytes
    value: Optional[bytes]  # None means a deletion
    seq: int


def _block_entries(block: bytes) -> Iterator[tuple[bytes, bytes]]:
    if len(block) < 4:
        return
    num_restarts = struct.unpack_from("<I", block, len(block) - 4)[0]
    end = len(block) - 4 - 4 * num_restarts
    pos = 0
    key = b""
    while pos < end:
        shared, pos = _varint(block, pos)
        non_shared, pos = _varint(block, pos)
        vlen, pos = _varint(block, pos)
        key = key[:shared] + block[pos:pos + non_shared]
        pos += non_shared
        yield key, block[pos:pos + vlen]
        pos += vlen


def _read_block(data: bytes, offset: int, size: int) -> bytes:
    raw = data[offset:offset + size]
    ctype = data[offset + size] if offset + size < len(data) else 0
    if ctype == 1:
        return snappy_decompress(raw)
    if ctype == 2:  # zstd (not used by Chromium today)
        raise ValueError("zstd blocks are not supported")
    return raw


def read_ldb(path: Path) -> Iterator[Record]:
    data = path.read_bytes()
    if len(data) < 48:
        return
    footer = data[-48:]
    _, p = _varint(footer, 0)
    _, p = _varint(footer, p)
    idx_off, p = _varint(footer, p)
    idx_size, p = _varint(footer, p)
    index = _read_block(data, idx_off, idx_size)
    for _, handle in _block_entries(index):
        off, q = _varint(handle, 0)
        size, _ = _varint(handle, q)
        try:
            block = _read_block(data, off, size)
        except Exception:
            continue
        for ikey, value in _block_entries(block):
            if len(ikey) < 8:
                continue
            tag = int.from_bytes(ikey[-8:], "little")
            yield Record(ikey[:-8], value if (tag & 0xFF) == 1 else None, tag >> 8)


def read_log(path: Path) -> Iterator[Record]:
    data = path.read_bytes()
    block_size = 32768
    pos = 0
    pending = bytearray()
    batches: list[bytes] = []
    while pos + 7 <= len(data):
        block_left = block_size - (pos % block_size)
        if block_left < 7:
            pos += block_left
            continue
        length, rtype = struct.unpack_from("<HB", data, pos + 4)
        payload = data[pos + 7:pos + 7 + length]
        pos += 7 + length
        if rtype == 1:
            batches.append(bytes(payload))
            pending.clear()
        elif rtype == 2:
            pending = bytearray(payload)
        elif rtype == 3:
            pending += payload
        elif rtype == 4:
            pending += payload
            batches.append(bytes(pending))
            pending.clear()
        elif rtype == 0 and length == 0:
            # zero padding at a block tail / preallocated file
            pos += block_left - 7 if block_left > 7 else 0
    for batch in batches:
        if len(batch) < 12:
            continue
        seq, count = struct.unpack_from("<QI", batch, 0)
        p = 12
        try:
            for i in range(count):
                kind = batch[p]
                p += 1
                klen, p = _varint(batch, p)
                key = batch[p:p + klen]
                p += klen
                if kind == 1:
                    vlen, p = _varint(batch, p)
                    value = batch[p:p + vlen]
                    p += vlen
                    yield Record(key, value, seq + i)
                else:
                    yield Record(key, None, seq + i)
        except (ValueError, IndexError):
            continue


def read_leveldb(folder: Path) -> dict[bytes, bytes]:
    """Latest live value for every key in a LevelDB folder."""
    best: dict[bytes, tuple[int, Optional[bytes]]] = {}
    files = sorted(folder.glob("*.ldb")) + sorted(folder.glob("*.log"))
    for f in files:
        reader = read_log if f.suffix == ".log" else read_ldb
        try:
            for rec in reader(f):
                cur = best.get(rec.key)
                if cur is None or rec.seq >= cur[0]:
                    best[rec.key] = (rec.seq, rec.value)
        except Exception:
            continue
    return {k: v for k, (_, v) in best.items() if v is not None}


# ------------------------------------------------------------- V8 values ---


class _Hole:
    pass


HOLE = _Hole()


class V8Reader:
    """Deserializer for V8's ValueSerializer wire format (as used by IndexedDB)."""

    def __init__(self, buf: bytes, pos: int = 0):
        self.buf = buf
        self.pos = pos
        self.objects: list[Any] = []
        self.version = 15

    def _byte(self) -> int:
        b = self.buf[self.pos]
        self.pos += 1
        return b

    def _varint(self) -> int:
        v, self.pos = _varint(self.buf, self.pos)
        return v

    def _zigzag(self) -> int:
        v = self._varint()
        return (v >> 1) ^ -(v & 1)

    def _double(self) -> float:
        v = struct.unpack_from("<d", self.buf, self.pos)[0]
        self.pos += 8
        return v

    def _bytes(self, n: int) -> bytes:
        b = self.buf[self.pos:self.pos + n]
        if len(b) != n:
            raise ValueError("truncated value")
        self.pos += n
        return b

    def read_header(self) -> None:
        # Blink and V8 each write 0xFF <version>; Blink may add a 0xFE trailer offset.
        while self.pos < len(self.buf):
            b = self.buf[self.pos]
            if b == 0xFF:
                self.pos += 1
                self.version = self._varint()
            elif b == 0xFE:
                self.pos += 1 + 8 + 4
            elif b == 0x00:
                self.pos += 1
            else:
                return

    def read(self) -> Any:
        tag = self._byte()
        while tag == 0x00:  # padding
            tag = self._byte()
        c = chr(tag)
        if c == "_":
            return None
        if c == "0":
            return None
        if c == "T":
            return True
        if c == "F":
            return False
        if c == "I":
            return self._zigzag()
        if c == "U":
            return self._varint()
        if c == "N":
            return self._double()
        if c == "Z":
            bits = self._varint()
            raw = self._bytes(bits // 2)
            val = int.from_bytes(raw, "little")
            return -val if bits & 1 else val
        if c == '"':
            return self._bytes(self._varint()).decode("latin-1")
        if c == "c":
            return self._bytes(self._varint()).decode("utf-16-le", "replace")
        if c == "S":
            return self._bytes(self._varint()).decode("utf-8", "replace")
        if c == "^":
            ref = self._varint()
            return self.objects[ref] if ref < len(self.objects) else None
        if c == "o":
            obj: dict = {}
            self.objects.append(obj)
            self._props(obj, "{")
            return obj
        if c == "A":
            n = self._varint()
            arr: list = []
            self.objects.append(arr)
            for _ in range(n):
                v = self.read()
                arr.append(None if v is HOLE else v)
            extra: dict = {}
            self._props(extra, "$")
            self._varint()
            return arr
        if c == "a":
            n = self._varint()
            sparse: dict = {}
            self.objects.append(sparse)
            self._props(sparse, "@")
            self._varint()
            out = [None] * min(n, 1_000_000)
            for k, v in sparse.items():
                if isinstance(k, int) and 0 <= k < len(out):
                    out[k] = v
            return out
        if c == "-":
            return HOLE
        if c == "D":
            d = self._double()
            self.objects.append(d)
            return d
        if c in "yx":
            self.objects.append(c == "y")
            return c == "y"
        if c == "n":
            d = self._double()
            self.objects.append(d)
            return d
        if c == "s":
            s = self.read()
            self.objects.append(s)
            return s
        if c == "z":
            return self.read()
        if c == "R":
            pattern = self.read()
            self._varint()
            self.objects.append(pattern)
            return pattern
        if c == ";":
            m: dict = {}
            self.objects.append(m)
            while True:
                if self.buf[self.pos] == ord(":"):
                    self.pos += 1
                    self._varint()
                    return m
                k = self.read()
                m[_hashable(k)] = self.read()
        if c == "'":
            st: list = []
            self.objects.append(st)
            while True:
                if self.buf[self.pos] == ord(","):
                    self.pos += 1
                    self._varint()
                    return st
                st.append(self.read())
        if c in "B~":  # ArrayBuffer (resizable ones also carry a max length)
            n = self._varint()
            if c == "~":
                self._varint()
            self.objects.append(None)
            self._bytes(n)
            if self.pos < len(self.buf) and self.buf[self.pos] == ord("V"):
                self.pos += 1
                self._view()
            return None
        if c == "V":
            self._view()
            return None
        if c == "r":  # Error object
            err: dict = {"error": True}
            while True:
                t = chr(self._byte())
                if t == ".":
                    return err
                if t in "m":
                    err["message"] = self.read()
                elif t == "s":
                    err["stack"] = self.read()
                elif t == "c":
                    err["cause"] = self.read()
                # prototype tags (E, R, F, S, T, U) carry no payload
        raise ValueError(f"unsupported V8 tag {tag:#x} at {self.pos - 1}")

    def _view(self) -> None:
        # ArrayBufferView over the buffer just read: subtag, offset, length[, flags]
        self._byte()
        self._varint()
        self._varint()
        if self.version >= 14:
            self._varint()
        self.objects.append(None)

    def _props(self, obj: dict, end: str) -> None:
        endb = ord(end)
        while True:
            if self.buf[self.pos] == endb:
                self.pos += 1
                self._varint()
                return
            k = self.read()
            v = self.read()
            obj[_hashable(k)] = None if v is HOLE else v


def _hashable(k: Any) -> Any:
    if isinstance(k, float) and k.is_integer():
        return int(k)
    if isinstance(k, (dict, list)):
        return repr(k)[:200]
    return k


def decode_idb_value(value: bytes, blob_dir: Optional[Path] = None) -> Any:
    """Decode an IndexedDB object-store value (or a blob file's contents)."""
    pos = 0
    # Object store values start with a varint record version; blob files don't.
    if value[:1] != b"\xff":
        _, pos = _varint(value, 0)
    body = value[pos:]
    if body[:2] == b"\xff\x11":  # Blink "requires processing" pseudo-version
        mode = body[2]
        if mode == 2:
            body = snappy_decompress(body[3:])
        elif mode == 1:
            raise LookupError("value is stored in an external blob")
    r = V8Reader(body)
    r.read_header()
    return r.read()


def decode_blob_file(path: Path) -> Any:
    return decode_idb_value(path.read_bytes())


# ------------------------------------------------------- HTTP simple cache ---

_SIMPLE_MAGIC = 0xFCFB6D1BA7725C30
_SIMPLE_EOF_MAGIC = 0xF4FA6F45970D41D8


@dataclass
class CacheEntry:
    url: str
    body: bytes
    headers: str
    path: Path


def read_simple_cache_entry(path: Path, want_body: bool = True) -> Optional[CacheEntry]:
    """Read one `<hash>_0` file of Chromium's simple HTTP cache."""
    try:
        data = path.read_bytes() if want_body else path.read_bytes()[:8192]
    except OSError:
        return None
    if len(data) < 24:
        return None
    magic, _, klen, _ = struct.unpack_from("<QIII", data, 0)
    if magic != _SIMPLE_MAGIC:
        return None
    key = data[24:24 + klen].decode("utf-8", "replace")
    url = key.split("/", 2)[-1] if key[:1].isdigit() and "/" in key else key
    body = b""
    headers = ""
    if want_body:
        rest = data[24 + klen:]
        # stream 1 (body) is followed by an EOF record, then stream 0 (headers)
        eof = rest.find(struct.pack("<Q", _SIMPLE_EOF_MAGIC))
        if eof >= 0:
            body = rest[:eof]
            hdr = rest[eof + 24:]
            end = hdr.find(struct.pack("<Q", _SIMPLE_EOF_MAGIC))
            headers = hdr[: end if end >= 0 else len(hdr)].decode("latin-1", "replace")
        else:
            body = rest
        enc = ""
        for line in headers.split("\x00"):
            if line.lower().startswith("content-encoding:"):
                enc = line.split(":", 1)[1].strip().lower()
        body = _decode_body(body, enc)
    return CacheEntry(url, body, headers, path)


def _decode_body(body: bytes, enc: str) -> bytes:
    try:
        if body[:4] == b"\x28\xb5\x2f\xfd" or enc == "zstd":
            return body  # zstd: not decodable without a library
        if enc == "gzip" or body[:2] == b"\x1f\x8b":
            return zlib.decompress(body, 16 + zlib.MAX_WBITS)
        if enc == "deflate":
            return zlib.decompress(body)
    except zlib.error:
        pass
    return body


# ---------------------------------------------------------------- IndexedDB ---


def idb_key_prefix(key: bytes) -> Optional[tuple[int, int, int, bytes]]:
    """Split an IndexedDB LevelDB key into (database id, object store id, index id, rest)."""
    if not key:
        return None
    b = key[0]
    dl, sl, il = (b >> 5) + 1, ((b >> 2) & 7) + 1, (b & 3) + 1
    p = 1
    if len(key) < p + dl + sl + il:
        return None
    db = int.from_bytes(key[p:p + dl], "little")
    p += dl
    store = int.from_bytes(key[p:p + sl], "little")
    p += sl
    index = int.from_bytes(key[p:p + il], "little")
    p += il
    return db, store, index, key[p:]


def idb_database_names(records: dict[bytes, bytes]) -> dict[int, str]:
    """Database id -> name, from the origin's global metadata records."""
    names: dict[int, str] = {}
    for k, v in records.items():
        pre = idb_key_prefix(k)
        if not pre or pre[:3] != (0, 0, 0) or pre[3][:1] != b"\xc9":  # DatabaseNameKey
            continue
        rest = pre[3]
        try:
            n, p = _varint(rest, 1)
            p += 2 * n  # origin
            n, p = _varint(rest, p)
            name = rest[p:p + 2 * n].decode("utf-16-be")
            dbid, _ = _varint(v, 0)
        except (ValueError, UnicodeDecodeError):
            continue
        names[dbid] = name
    return names


def iter_idb_values(leveldb_dir: Path, blob_dir: Path, database_names: set[str],
                    decode_blob=decode_blob_file) -> Iterator[Any]:
    """Every decodable object-store value of the named databases, inline or in blob files."""
    records = read_leveldb(leveldb_dir)
    wanted = {i for i, n in idb_database_names(records).items() if n in database_names}
    for k, v in records.items():
        pre = idb_key_prefix(k)
        if not pre or pre[0] not in wanted or pre[2] != 1:  # index 1 = object store data
            continue
        try:
            yield decode_idb_value(v)
        except Exception:
            continue  # blob-backed values are read from the blob folder below
    for db in wanted:
        folder = blob_dir / format(db, "x")
        if not folder.is_dir():
            continue
        for f in folder.rglob("*"):
            if f.is_file():
                try:
                    val = decode_blob(f)
                except Exception:
                    continue
                if val is not None:
                    yield val
