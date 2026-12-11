"""Decode and transcode framed Thrift call recordings ("tapes").

A tape is a forward-only byte stream of standard Thrift *framed* messages::

    +----------------+-----------------------------------+
    | i32 body len   | Thrift message body               |
    +----------------+-----------------------------------+

Each body carries exactly one ``CALL`` or ``ONEWAY`` message: a message
header (method name, message type, sequence id) followed by the root
parameter struct.  No IDL is required or used.  Every field and container is
copied structurally, so fields unknown to the transcoder survive unchanged.

Public entry points
-------------------

``transcode_tape(source, input_protocol, output_protocol=None, **options)``
    Return a :class:`TapeTranscoder`.  Iterating it yields one result per
    input frame, in tape order:

    * :class:`TranscodedFrame` for every good frame.  Its ``output`` member
      is a complete standard Thrift framed message in the *other* protocol,
      backed by a temporary file so large frames are never held in memory.
    * :class:`FrameDiagnostic` for every bad frame.  The frame is never
      converted into a call and no partial output is published.
    * :class:`TapeError` if the outer framing itself is broken.  This is
      fatal: it is reported once and iteration stops (an untrustworthy frame
      boundary is never resynchronised).

``decode_tape(...)``
    Validate a tape without producing output.  The same result objects are
    yielded, with ``output`` set to ``None``.

Both functions keep no global state.  Calling them repeatedly in one process
is supported, including after an earlier tape stopped with a :class:`TapeError`.
Output files of a transcoder stay valid until that transcoder is closed.

Wire rules implemented
----------------------

* Input ``binary`` is the strict, versioned dialect (``0x80010000 | type``);
  input ``compact`` is the standard ``0x82`` dialect.  Output always uses the
  strict standard dialect of the *other* protocol.
* Message types other than ``CALL`` (1) and ``ONEWAY`` (4) are rejected.
* Sequence ids must fit a non-negative i32.
* A frame body may not exceed 160 MiB; structs and containers may not nest
  deeper than 32 levels, the root parameter struct included.
* Compact integers are range-checked against the width of the type they
  encode (i16/i32/i64, field ids, collection sizes, sequence ids).
* Boolean, byte, i16, i32, i64, double, string/binary, struct, list, set and
  map are supported.  Strings are treated as raw bytes and need not be UTF-8.
  Doubles are copied bit-for-bit.  Field and container-entry order is kept.
* Errors inside an otherwise well-framed body report the 1-based frame
  number, the zero-based byte position from the start of the tape, and a
  reason.  Missing bytes may point at the end of the frame's range.
"""

from __future__ import annotations

import os
import shutil
import struct
import tempfile
from typing import Any, BinaryIO, Iterator, Optional

__all__ = [
    "MAX_FRAME_SIZE",
    "MAX_DEPTH",
    "TapeError",
    "FrameDiagnostic",
    "TranscodedFrame",
    "FrameOutput",
    "TapeTranscoder",
    "transcode_tape",
    "decode_tape",
    "normalize_protocol",
]

# 160 MiB, the largest accepted outer frame body.
MAX_FRAME_SIZE = 160 * 1024 * 1024
# Structs and containers may nest this deep; the root struct counts as 1.
MAX_DEPTH = 32

# TType values that may appear on the wire as a field/element/key/value type.
_BINARY_VALUE_TYPES = frozenset((2, 3, 4, 6, 8, 10, 11, 12, 13, 14, 15))
_BINARY_STRING = 11
_BINARY_BOOL = 2
_BINARY_STRUCT = 12
_BINARY_MAP = 13
_BINARY_SET = 14
_BINARY_LIST = 15

# CompactType values.
_C_STOP = 0
_C_TRUE = 1
_C_FALSE = 2
_C_BYTE = 3
_C_I16 = 4
_C_I32 = 5
_C_I64 = 6
_C_DOUBLE = 7
_C_BINARY = 8
_C_LIST = 9
_C_SET = 10
_C_MAP = 11
_C_STRUCT = 12

_CTYPE_TO_TTYPE = {
    _C_BYTE: 3,
    _C_I16: 6,
    _C_I32: 8,
    _C_I64: 10,
    _C_DOUBLE: 4,
    _C_BINARY: 11,
    _C_LIST: 15,
    _C_SET: 14,
    _C_MAP: 13,
    _C_STRUCT: 12,
}
_TTYPE_TO_CTYPE = {
    2: _C_TRUE,
    3: _C_BYTE,
    6: _C_I16,
    8: _C_I32,
    10: _C_I64,
    4: _C_DOUBLE,
    11: _C_BINARY,
    15: _C_LIST,
    14: _C_SET,
    13: _C_MAP,
    12: _C_STRUCT,
}

_PROTOCOL_ALIASES = {
    "binary": "binary",
    "bin": "binary",
    "compact": "compact",
}

_READ_CHUNK = 1024 * 1024


def normalize_protocol(value: Any) -> str:
    """Return ``"binary"`` or ``"compact"`` for a protocol name/object."""
    if isinstance(value, str):
        try:
            return _PROTOCOL_ALIASES[value.strip().lower()]
        except KeyError:
            pass
    name = getattr(value, "__name__", str(value)).lower()
    if "compact" in name:
        return "compact"
    if "binary" in name or "cybin" in name:
        return "binary"
    raise ValueError(
        "unsupported protocol %r; expected 'binary' or 'compact'" % (value,))


class TapeError(Exception):
    """An unrecoverable problem with the tape as a whole.

    Raised (or yielded, for fatal outer-frame failures) when no trustworthy
    frame boundary can be established.  See :attr:`reason`.
    """

    def __init__(self, reason: str, position: Optional[int] = None,
                 frame_index: Optional[int] = None,
                 category: str = "outer") -> None:
        super().__init__(reason)
        self.reason = reason
        self.position = position
        self.frame_index = frame_index
        self.category = category
        self.fatal = True

    def __str__(self) -> str:
        if self.frame_index is not None and self.position is not None:
            return "tape error at byte %d (after frame %d): %s" % (
                self.position, self.frame_index - 1, self.reason)
        return "tape error: %s" % (self.reason,)


class FrameDiagnostic:
    """A bad frame inside an intact outer frame.

    Attributes
    ----------
    frame_index:
        1-based index of the source frame on the tape.
    frame_offset:
        Byte offset of the outer frame's length header.
    position:
        Zero-based byte offset of the error from the start of the tape.
    category:
        Short machine-readable class, e.g. ``"missing_stop"``,
        ``"invalid_type"``, ``"truncated"``, ``"trailing_bytes"``.
    reason:
        Human-readable explanation.
    """

    __slots__ = ("frame_index", "frame_offset", "position", "category",
                 "reason")

    fatal = False

    def __init__(self, frame_index: int, frame_offset: int, position: int,
                 category: str, reason: str) -> None:
        self.frame_index = frame_index
        self.frame_offset = frame_offset
        self.position = position
        self.category = category
        self.reason = reason

    @property
    def index(self) -> int:
        return self.frame_index

    @property
    def offset(self) -> int:
        return self.frame_offset

    def as_dict(self) -> dict:
        return {
            "frame_index": self.frame_index,
            "frame_offset": self.frame_offset,
            "position": self.position,
            "category": self.category,
            "reason": self.reason,
            "fatal": False,
        }

    def __repr__(self) -> str:
        return ("FrameDiagnostic(frame_index=%d, position=%d, category=%r, "
                "reason=%r)" % (self.frame_index, self.position,
                                self.category, self.reason))

    def __str__(self) -> str:
        return "frame %d: %s at byte %d (%s)" % (
            self.frame_index, self.reason, self.position, self.category)


class FrameOutput:
    """A complete framed output message backed by a temporary file.

    ``size`` counts the 4-byte outer length header and the body.  Use
    :meth:`open`, :meth:`iter_chunks` or :meth:`write_to` for large frames;
    :meth:`read` materialises the whole frame and is meant for small ones.
    """

    def __init__(self, path: str, size: int, body_size: int,
                 owner: "TapeTranscoder") -> None:
        self._path = path
        self.size = size
        self.body_size = body_size
        self._owner = owner
        self._closed = False

    @property
    def path(self) -> str:
        return self._path

    def open(self) -> BinaryIO:
        return open(self._path, "rb")

    def iter_chunks(self, chunk_size: int = _READ_CHUNK) -> Iterator[bytes]:
        with self.open() as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                yield chunk

    def write_to(self, out: BinaryIO) -> int:
        written = 0
        for chunk in self.iter_chunks():
            out.write(chunk)
            written += len(chunk)
        return written

    def read(self) -> bytes:
        with self.open() as f:
            return f.read()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            try:
                os.unlink(self._path)
            except OSError:
                pass

    def __enter__(self) -> "FrameOutput":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __len__(self) -> int:
        return self.size

    def __del__(self) -> None:
        # The owning transcoder normally removes the whole directory first.
        try:
            self.close()
        except Exception:
            pass

    def __repr__(self) -> str:
        return "FrameOutput(size=%d, path=%r)" % (self.size, self._path)


class TranscodedFrame:
    """A good input frame and its transcoded counterpart.

    ``method_name`` is the decoded method name (``None`` only if the name
    exceeded the internal retention cap), ``message_type`` is 1 (CALL) or
    4 (ONEWAY), and ``seqid`` is the Thrift message sequence id.
    ``output`` is a :class:`FrameOutput`, or ``None`` for ``decode_tape``.
    """

    __slots__ = ("frame_index", "frame_offset", "body_size", "method_name",
                 "message_type", "seqid", "output")

    fatal = False

    def __init__(self, frame_index: int, frame_offset: int, body_size: int,
                 method_name: Optional[str], message_type: int, seqid: int,
                 output: Optional[FrameOutput]) -> None:
        self.frame_index = frame_index
        self.frame_offset = frame_offset
        self.body_size = body_size
        self.method_name = method_name
        self.message_type = message_type
        self.seqid = seqid
        self.output = output

    @property
    def index(self) -> int:
        return self.frame_index

    @property
    def offset(self) -> int:
        return self.frame_offset

    @property
    def message_type_name(self) -> str:
        return "ONEWAY" if self.message_type == 4 else "CALL"

    def as_dict(self) -> dict:
        return {
            "frame_index": self.frame_index,
            "frame_offset": self.frame_offset,
            "body_size": self.body_size,
            "method_name": self.method_name,
            "message_type": self.message_type,
            "seqid": self.seqid,
            "output_size": self.output.size if self.output else None,
        }

    def __repr__(self) -> str:
        return ("TranscodedFrame(frame_index=%d, method_name=%r, "
                "message_type=%d, seqid=%d, output=%r)" % (
                    self.frame_index, self.method_name, self.message_type,
                    self.seqid, self.output))


class _FrameError(Exception):
    """Internal: a well-framed body could not be decoded."""

    def __init__(self, category: str, position: int, reason: str) -> None:
        super().__init__(reason)
        self.category = category
        self.position = position
        self.reason = reason


class _WriterError(Exception):
    """Internal: output encoding failed (should only happen on I/O error)."""


def _u32(value: int) -> bytes:
    return struct.pack("!I", value)


def _i32(value: int) -> bytes:
    return struct.pack("!i", value)


def _zigzag(value: int, bits: int) -> int:
    return ((value << 1) ^ (value >> (bits - 1))) & ((1 << bits) - 1)


class _Source:
    """Buffered, forward-only reader over a file descriptor.

    ``pos`` is the number of bytes consumed so far, which is also the
    zero-based position from the start of the tape.
    """

    __slots__ = ("_fd", "pos", "_buf", "_buf_start", "_eof", "_chunk")

    def __init__(self, fd: int, chunk: int = _READ_CHUNK) -> None:
        self._fd = fd
        self.pos = 0
        self._buf = b""
        self._buf_start = 0
        self._eof = False
        self._chunk = chunk

    def _fill(self, need: int) -> bool:
        """Ensure at least ``need`` unread bytes are buffered, if possible."""
        avail = len(self._buf) - self._buf_start
        if avail >= need:
            return True
        if self._eof:
            return False
        # Compact what is left, then read in large chunks.
        self._buf = self._buf[self._buf_start:]
        self._buf_start = 0
        while len(self._buf) < need:
            chunk = os.read(self._fd, max(self._chunk, need - len(self._buf)))
            if not chunk:
                self._eof = True
                break
            self._buf += chunk
        return len(self._buf) - self._buf_start >= need

    def peek(self, need: int) -> bytes:
        """Return up to ``need`` bytes without consuming them."""
        self._fill(need)
        return self._buf[self._buf_start:self._buf_start + need]

    def take(self, need: int) -> bytes:
        """Consume exactly ``need`` bytes, or raise EOFError."""
        if not self._fill(need):
            raise EOFError("unexpected end of tape")
        start = self._buf_start
        self._buf_start += need
        self.pos += need
        return self._buf[start:start + need]

    def at_eof(self) -> bool:
        return not self._fill(1)


class _OuterTruncated(Exception):
    pass


class _BodyFile:
    """A seekable, *bounded* view of one outer frame's body file.

    ``pos`` is relative to the body start; ``end_abs`` is the absolute tape
    offset one past the body.  Reads never cross the declared body end.
    """

    __slots__ = ("f", "size", "pos", "end_abs", "base_abs")

    def __init__(self, f: BinaryIO, size: int, base_abs: int) -> None:
        self.f = f
        self.size = size
        self.pos = 0
        self.base_abs = base_abs
        self.end_abs = base_abs + size

    def abs_pos(self) -> int:
        return self.base_abs + self.pos

    def _need(self, n: int) -> None:
        if n > self.size - self.pos:
            raise _FrameError(
                "truncated", self.end_abs,
                "value extends past the end of the frame")

    def read(self, n: int) -> bytes:
        self._need(n)
        data = self.f.read(n)
        if len(data) != n:
            raise _OuterTruncated("short read from spooled frame")
        self.pos += n
        return data

    def read_byte(self) -> int:
        return self.read(1)[0]

    def read_i16(self) -> int:
        return struct.unpack("!h", self.read(2))[0]

    def read_i32(self) -> int:
        return struct.unpack("!i", self.read(4))[0]

    def skip(self, n: int) -> None:
        self._need(n)
        self.f.seek(n, os.SEEK_CUR)
        self.pos += n

    def copy_to(self, out: Optional["_OutFile"], n: int) -> None:
        """Copy ``n`` bytes to ``out`` (or skip them), in bounded chunks."""
        self._need(n)
        remaining = n
        while remaining:
            chunk = self.f.read(min(remaining, _READ_CHUNK))
            if not chunk:
                raise _OuterTruncated("short read from spooled frame")
            if out is not None:
                out.write(chunk)
            remaining -= len(chunk)
            self.pos += len(chunk)


class _OutFile:
    __slots__ = ("f", "size", "last_fid", "fid_stack")

    def __init__(self, f: BinaryIO) -> None:
        self.f = f
        self.size = 0
        self.last_fid = 0
        self.fid_stack = []

    def write(self, data: bytes) -> None:
        self.f.write(data)
        self.size += len(data)

    def write_varint(self, value: int) -> None:
        out = bytearray()
        while True:
            if value & ~0x7F == 0:
                out.append(value)
                break
            out.append((value & 0x7F) | 0x80)
            value >>= 7
        self.write(bytes(out))


def _check_container_fits(body: _BodyFile, size: int,
                          min_entry_bytes: int) -> None:
    """Reject counts that cannot possibly fit, before looping over them."""
    if size and size * min_entry_bytes > body.size - body.pos:
        raise _FrameError(
            "truncated", body.end_abs,
            "container size %d cannot fit in the frame" % size)


def _read_varint(body: _BodyFile, bits: int, what: str) -> int:
    """Read an unsigned LEB128 value that must fit in ``bits`` bits."""
    value = 0
    shift = 0
    while True:
        if body.pos >= body.size:
            raise _FrameError(
                "truncated", body.end_abs,
                "%s: value extends past the end of the frame" % what)
        pos = body.abs_pos()
        byte = body.read_byte()
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            if value >> bits:
                raise _FrameError(
                    "integer_overflow", pos,
                    "%s: Compact varint exceeds %d bits" % (what, bits))
            return value
        shift += 7
        if shift >= bits + 7:
            raise _FrameError(
                "integer_overflow", pos,
                "%s: Compact varint exceeds %d bits" % (what, bits))


def _varint_size(value: int) -> int:
    size = 1
    while value >= 0x80:
        value >>= 7
        size += 1
    return size


class _Message:
    __slots__ = ("name", "ttype", "seqid")

    def __init__(self, name: Optional[str], ttype: int, seqid: int) -> None:
        self.name = name
        self.ttype = ttype
        self.seqid = seqid


def _check_message_type(ttype: int, pos: int) -> None:
    if ttype not in (1, 4):
        raise _FrameError(
            "invalid_message_type", pos,
            "unsupported message type %d (only CALL=1 and ONEWAY=4 are "
            "accepted)" % ttype)


def _check_seqid(seqid: int, pos: int) -> None:
    if seqid < 0:
        raise _FrameError(
            "invalid_seqid", pos,
            "sequence id %d is negative; a non-negative i32 is required"
            % seqid)


# ---------------------------------------------------------------------------
# Reader side: Binary and Compact inputs -> structural model -> writer
# ---------------------------------------------------------------------------

# Nesting limit for the frame currently being parsed.  Per-transcoder state
# is still kept in TapeTranscoder; this is set for the duration of a parse.
reader_max_depth = [MAX_DEPTH]
#
# ``out`` names the *output* format: "binary" or "compact".  Readers parse
# the input format and immediately emit the corresponding output encoding.
# ``out`` may be None for validation-only runs (decode_tape); in that case
# payloads are skipped in bounded chunks.


class _BinaryReader:
    fmt = "binary"

    def __init__(self, body: _BodyFile, out: Optional[_OutFile],
                 output_protocol: Optional[str]) -> None:
        self.body = body
        self.body_writer = out
        self.out = output_protocol
        self._cw = _writer_for(output_protocol)

    # -- message header -----------------------------------------------------
    def read_message(self) -> _Message:
        body = self.body
        start = body.abs_pos()
        first = body.read_i32()
        if first < 0:
            if (first & -65536) != -2147418112:
                raise _FrameError(
                    "invalid_message_header", start,
                    "bad Binary version header 0x%08x" % (first & 0xFFFFFFFF))
            ttype = first & 0xFF
            _check_message_type(ttype, start)
            name_pos = body.abs_pos()
            name_len = body.read_i32()
            if name_len < 0:
                raise _FrameError("invalid_length", name_pos,
                                  "negative method name length %d" % name_len)
            if name_len > body.size - body.pos:
                raise _FrameError("truncated", body.end_abs,
                                  "method name extends past the frame end")
            name = body.read(name_len).decode("utf-8", "surrogateescape")
        else:
            # Unversioned message, as accepted by non-strict Thrift readers.
            name_pos = start
            if first > body.size - body.pos:
                raise _FrameError("truncated", body.end_abs,
                                  "method name extends past the frame end")
            name = body.read(first).decode("utf-8", "surrogateescape")
            ttype = body.read_byte()
            _check_message_type(ttype, body.abs_pos() - 1)
        seqid = body.read_i32()
        _check_seqid(seqid, body.abs_pos() - 4)
        msg = _Message(name, ttype, seqid)
        self.write_message(msg)
        return msg

    def write_message(self, msg: _Message) -> None:
        if self.out is not None:
            cw = self._cw
            assert cw is not None
            cw.message(self.body_writer, msg)

    # -- values --------------------------------------------------------------
    def struct(self, depth: int) -> None:
        body = self.body
        if depth > reader_max_depth[0]:
            raise _FrameError("depth_exceeded", body.abs_pos(),
                              "nesting deeper than %d levels" % MAX_DEPTH)
        out = self.body_writer
        cw = self._cw
        if out is not None:
            assert cw is not None
            cw.begin_struct(out)
        while True:
            type_pos = body.abs_pos()
            if body.pos >= body.size:
                raise _FrameError("missing_stop", body.end_abs,
                                  "struct ends without a STOP field")
            ctype = body.read_byte()
            if ctype == 0:
                if out is not None:
                    cw.field_stop(out)
                cw.end_struct(out)
                return
            if ctype not in _BINARY_VALUE_TYPES:
                raise _FrameError("invalid_type", type_pos,
                                  "invalid Binary field type %d" % ctype)
            fid_pos = body.abs_pos()
            if body.pos + 2 > body.size:
                raise _FrameError("truncated", body.end_abs,
                                  "field header extends past the frame end")
            fid = body.read_i16()
            if fid < 0:
                raise _FrameError("invalid_field_id", fid_pos,
                                  "negative field id %d" % fid)
            if ctype == 2:
                bpos = body.abs_pos()
                b = body.read_byte()
                if b not in (0, 1):
                    raise _FrameError(
                        "invalid_bool", bpos,
                        "Binary BOOL byte must be 0 or 1, got %d" % b)
                if out is not None:
                    assert cw is not None
                    cw.bool_field(out, fid, bool(b))
                continue
            if out is not None:
                assert cw is not None
                cw.field_header(out, ctype, fid)
            self.value(ctype, depth)

    def value(self, ttype: int, depth: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if ttype == 2:
            pos = body.abs_pos()
            b = body.read_byte()
            if b not in (0, 1):
                raise _FrameError("invalid_bool", pos,
                                  "Binary BOOL byte must be 0 or 1, got %d"
                                  % b)
            if out is not None:
                assert cw is not None
                cw.bool_value(out, bool(b))
        elif ttype == 3:
            data = body.read(1)
            if out is not None:
                assert cw is not None
                cw.int(out, 3, data, 8)
        elif ttype == 4:
            data = body.read(8)
            if out is not None:
                assert cw is not None
                cw.double(out, data, ">")
        elif ttype == 6:
            data = body.read(2)
            if out is not None:
                assert cw is not None
                cw.int(out, 6, data, 16)
        elif ttype == 8:
            data = body.read(4)
            if out is not None:
                assert cw is not None
                cw.int(out, 8, data, 32)
        elif ttype == 10:
            data = body.read(8)
            if out is not None:
                assert cw is not None
                cw.int(out, 10, data, 64)
        elif ttype == 11:
            len_pos = body.abs_pos()
            length = body.read_i32()
            if length < 0:
                raise _FrameError("invalid_length", len_pos,
                                  "negative string length %d" % length)
            if length > body.size - body.pos:
                raise _FrameError("truncated", body.end_abs,
                                  "string length %d extends past the frame "
                                  "end" % length)
            if out is not None:
                assert cw is not None
                cw.string_prefix(out, length)
            body.copy_to(out, length)
        elif ttype == 12:
            self.struct(depth + 1)
        elif ttype == 13:
            self.map(depth + 1)
        elif ttype in (14, 15):
            self.list(depth + 1, ttype)
        else:
            raise _FrameError("invalid_type", body.abs_pos(),
                              "invalid Binary type id %d" % ttype)

    def list(self, depth: int, ttype: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if depth > reader_max_depth[0]:
            raise _FrameError("depth_exceeded", body.abs_pos(),
                              "nesting deeper than %d levels" % MAX_DEPTH)
        if body.pos + 5 > body.size:
            raise _FrameError("truncated", body.end_abs,
                              "container header extends past the frame end")
        type_pos = body.abs_pos()
        etype = body.read_byte()
        size_pos = body.abs_pos()
        size = body.read_i32()
        if etype not in _BINARY_VALUE_TYPES:
            raise _FrameError("invalid_type", type_pos,
                              "invalid Binary element type %d" % etype)
        if size < 0:
            raise _FrameError("invalid_length", size_pos,
                              "negative container size %d" % size)
        _check_container_fits(body, size, 1)
        if out is not None:
            assert cw is not None
            cw.list_begin(out, ttype, etype, size)
        for _ in range(size):
            self.value(etype, depth)

    def map(self, depth: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if depth > reader_max_depth[0]:
            raise _FrameError("depth_exceeded", body.abs_pos(),
                              "nesting deeper than %d levels" % MAX_DEPTH)
        if body.pos + 6 > body.size:
            raise _FrameError("truncated", body.end_abs,
                              "map header extends past the frame end")
        types_pos = body.abs_pos()
        ktype = body.read_byte()
        vtype = body.read_byte()
        size_pos = body.abs_pos()
        size = body.read_i32()
        if ktype not in _BINARY_VALUE_TYPES:
            raise _FrameError("invalid_type", types_pos,
                              "invalid Binary map key type %d" % ktype)
        if vtype not in _BINARY_VALUE_TYPES:
            raise _FrameError("invalid_type", types_pos + 1,
                              "invalid Binary map value type %d" % vtype)
        if size < 0:
            raise _FrameError("invalid_length", size_pos,
                              "negative map size %d" % size)
        _check_container_fits(body, size, 1)
        if out is not None:
            assert cw is not None
            cw.map_begin(out, ktype, vtype, size)
        for _ in range(size):
            self.value(ktype, depth)
            self.value(vtype, depth)


def _container_ttype(ctype: int, pos: int, what: str) -> int:
    if ctype == _C_TRUE or ctype == _C_FALSE:
        return 2
    try:
        return _CTYPE_TO_TTYPE[ctype]
    except KeyError:
        raise _FrameError("invalid_type", pos,
                          "invalid Compact %s type %d" % (what, ctype)) \
            from None


class _CompactReader:
    fmt = "compact"

    def __init__(self, body: _BodyFile, out: Optional[_OutFile],
                 output_protocol: Optional[str]) -> None:
        self.body = body
        self.body_writer = out
        self.out = output_protocol
        self._cw = _writer_for(output_protocol)

    def read_message(self) -> _Message:
        body = self.body
        start = body.abs_pos()
        proto_id = body.read_byte()
        if proto_id != 0x82:
            raise _FrameError("invalid_message_header", start,
                              "bad Compact protocol id 0x%02x (expected "
                              "0x82)" % proto_id)
        vt_pos = body.abs_pos()
        ver_type = body.read_byte()
        version = ver_type & 0x1F
        ttype = (ver_type >> 5) & 0x07
        if version != 1:
            raise _FrameError("invalid_message_header", vt_pos,
                              "bad Compact version %d (expected 1)" % version)
        _check_message_type(ttype, vt_pos)
        seq_pos = body.abs_pos()
        seqid = _read_varint(body, 32, "sequence id")
        if seqid >> 31:
            raise _FrameError("integer_overflow", seq_pos,
                              "sequence id %d does not fit a signed i32"
                              % seqid)
        _check_seqid(seqid, seq_pos)
        name_len = _read_varint(body, 32, "method name length")
        if name_len > body.size - body.pos:
            raise _FrameError("truncated", body.end_abs,
                              "method name extends past the frame end")
        name = body.read(name_len).decode("utf-8", "surrogateescape")
        msg = _Message(name, ttype, seqid)
        if self.out is not None:
            cw = self._cw
            assert cw is not None
            cw.message(self.body_writer, msg)
        return msg

    def struct(self, depth: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if depth > reader_max_depth[0]:
            raise _FrameError("depth_exceeded", body.abs_pos(),
                              "nesting deeper than %d levels" % MAX_DEPTH)
        last_fid = 0
        if out is not None:
            assert cw is not None
            cw.begin_struct(out)
        while True:
            if body.pos >= body.size:
                raise _FrameError("missing_stop", body.end_abs,
                                  "struct ends without a STOP field")
            hdr_pos = body.abs_pos()
            field_type = body.read_byte()
            if field_type == _C_STOP:
                if out is not None:
                    assert cw is not None
                    cw.field_stop(out)
                return
            ctype = field_type & 0x0F
            delta = field_type >> 4
            if ctype != _C_TRUE and ctype != _C_FALSE \
                    and ctype not in _CTYPE_TO_TTYPE:
                raise _FrameError("invalid_type", hdr_pos,
                                  "invalid Compact field type %d" % ctype)
            if delta == 0:
                fid_pos = body.abs_pos()
                raw_fid = _read_varint(body, 16, "field id")
                if raw_fid >> 16:
                    raise _FrameError("integer_overflow", fid_pos,
                                      "field id exceeds the i16 wire width")
                fid = (raw_fid >> 1) ^ -(raw_fid & 1)
                if fid < 0:
                    raise _FrameError("invalid_field_id", fid_pos,
                                      "negative field id %d" % fid)
            else:
                fid = last_fid + delta
                if fid < 0:
                    raise _FrameError("invalid_field_id", hdr_pos,
                                      "field id overflow")
            last_fid = fid
            if ctype == _C_TRUE or ctype == _C_FALSE:
                if out is not None:
                    assert cw is not None
                    cw.bool_field(out, fid, ctype == _C_TRUE)
                continue
            ttype = _CTYPE_TO_TTYPE[ctype]
            if out is not None:
                assert cw is not None
                cw.field_header(out, ttype, fid, None)
            self.value(ttype, depth)

    def value(self, ttype: int, depth: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if ttype == 2:
            pos = body.abs_pos()
            ctype = body.read_byte()
            if ctype == _C_TRUE:
                value = True
            elif ctype == _C_FALSE:
                value = False
            else:
                raise _FrameError("invalid_bool", pos,
                                  "invalid Compact boolean byte %d" % ctype)
            if out is not None:
                assert cw is not None
                cw.bool_value(out, value)
        elif ttype == 3:
            data = body.read(1)
            if out is not None:
                assert cw is not None
                cw.int(out, 3, data, 8)
        elif ttype == 4:
            data = body.read(8)
            if out is not None:
                assert cw is not None
                cw.double(out, data, "<")
        elif ttype in (6, 8, 10):
            bits = {6: 16, 8: 32, 10: 64}[ttype]
            pos = body.abs_pos()
            raw = _read_varint(body, bits, "i%d" % bits)
            if out is not None:
                assert cw is not None
                cw.int(out, ttype, raw, bits, zigzag=True, pos=pos)
        elif ttype == 11:
            len_pos = body.abs_pos()
            length = _read_varint(body, 32, "string length")
            if length >> 31:
                raise _FrameError("integer_overflow", len_pos,
                                  "string length does not fit a signed i32")
            if length > body.size - body.pos:
                raise _FrameError("truncated", body.end_abs,
                                  "string length %d extends past the frame "
                                  "end" % length)
            if out is not None:
                assert cw is not None
                cw.string_prefix(out, length)
            body.copy_to(out, length)
        elif ttype == 12:
            self.struct(depth + 1)
        elif ttype == 13:
            self.map(depth + 1)
        elif ttype in (14, 15):
            self.list(depth + 1, ttype)
        else:
            raise _FrameError("invalid_type", body.abs_pos(),
                              "invalid Compact type %d" % ttype)

    def list(self, depth: int, ttype: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if depth > reader_max_depth[0]:
            raise _FrameError("depth_exceeded", body.abs_pos(),
                              "nesting deeper than %d levels" % MAX_DEPTH)
        hdr_pos = body.abs_pos()
        size_type = body.read_byte()
        size = size_type >> 4
        etype = size_type & 0x0F
        # In a container header, 1/2 are the boolean element types.
        if etype in (_C_TRUE, _C_FALSE):
            elem_ttype = 2
        elif etype in _CTYPE_TO_TTYPE:
            elem_ttype = _CTYPE_TO_TTYPE[etype]
        else:
            raise _FrameError("invalid_type", hdr_pos,
                              "invalid Compact element type %d" % etype)
        if size == 15:
            size_pos = body.abs_pos()
            size = _read_varint(body, 32, "container size")
            if size >> 31:
                raise _FrameError("integer_overflow", size_pos,
                                  "container size does not fit a signed i32")
        _check_container_fits(body, size, 1)
        if out is not None:
            cw.list_begin(out, ttype, elem_ttype, size)
        for _ in range(size):
            self.value(elem_ttype, depth)

    def map(self, depth: int) -> None:
        body = self.body
        out = self.body_writer
        cw = self._cw
        if depth > reader_max_depth[0]:
            raise _FrameError("depth_exceeded", body.abs_pos(),
                              "nesting deeper than %d levels" % MAX_DEPTH)
        size_pos = body.abs_pos()
        size = _read_varint(body, 32, "map size")
        if size >> 31:
            raise _FrameError("integer_overflow", size_pos,
                              "map size does not fit a signed i32")
        ktype = vtype = 0
        if size:
            types_pos = body.abs_pos()
            types = body.read_byte()
            kctype, vctype = types >> 4, types & 0x0F
            ktype = _container_ttype(kctype, types_pos, "map key")
            vtype = _container_ttype(vctype, types_pos, "map value")
        _check_container_fits(body, size, 1)
        if out is not None:
            assert cw is not None
            cw.map_begin(out, ktype, vtype, size)
        for _ in range(size):
            self.value(ktype, depth)
            self.value(vtype, depth)


# ---------------------------------------------------------------------------
# Writer side: emit the *other* protocol's standard encoding
# ---------------------------------------------------------------------------

_BINARY_OF = {
    2: 2, 3: 3, 4: 4, 6: 6, 8: 8, 10: 10, 11: 11,
    12: 12, 13: 13, 14: 14, 15: 15,
}

_COMPACT_OF = {
    2: _C_TRUE, 3: _C_BYTE, 4: _C_DOUBLE, 6: _C_I16, 8: _C_I32, 10: _C_I64,
    11: _C_BINARY, 12: _C_STRUCT, 13: _C_MAP, 14: _C_SET, 15: _C_LIST,
}


class _BinaryWriter:
    """Emits the standard strict Binary dialect."""

    fmt = "binary"

    # -- message -------------------------------------------------------------
    def message(self, out: _OutFile, msg: _Message) -> None:
        name = msg.name.encode("utf-8", "surrogateescape") if msg.name else b""
        out.write(_i32(-2147418112 | msg.ttype))
        out.write(_i32(len(name)))
        out.write(name)
        out.write(_i32(msg.seqid))

    # -- structs -------------------------------------------------------------
    def begin_struct(self, out: _OutFile) -> None:
        pass

    def end_struct(self, out: _OutFile) -> None:
        pass

    def field_header(self, out: _OutFile, ttype: int, fid: int,
                     bool_value: Any = None) -> None:
        out.write(bytes((_BINARY_OF[ttype],)))
        out.write(struct.pack("!h", fid))

    def bool_field(self, out: _OutFile, fid: int, value: bool) -> None:
        out.write(bytes((2,)))
        out.write(struct.pack("!h", fid))
        out.write(b"\x01" if value else b"\x00")

    def field_stop(self, out: _OutFile) -> None:
        out.write(b"\x00")

    # -- values --------------------------------------------------------------
    def bool_value(self, out: _OutFile, value: bool) -> None:
        out.write(b"\x01" if value else b"\x00")

    def int(self, out: _OutFile, ttype: int, raw: Any, bits: int,
            zigzag: bool = False, pos: int = 0) -> None:
        if ttype == 3:
            if zigzag:
                value = ((raw >> 1) ^ -(raw & 1))
                if not -128 <= value <= 127:
                    raise _FrameError("integer_overflow", pos,
                                      "BYTE value out of range")
            else:
                value = struct.unpack("!b", raw)[0]
            out.write(struct.pack("!b", value))
            return
        if zigzag:
            value = (raw >> 1) ^ -(raw & 1)
        else:
            value = struct.unpack({16: "!h", 32: "!i", 64: "!q"}[bits], raw)[0]
        out.write(struct.pack({16: "!h", 32: "!i", 64: "!q"}[bits], value))

    def double(self, out: _OutFile, raw: bytes, endian: str) -> None:
        if endian == ">":
            out.write(raw)
        else:  # compact stores little-endian; binary wants big-endian
            out.write(raw[::-1])

    def string_prefix(self, out: _OutFile, length: int) -> None:
        out.write(_i32(length))

    def list_begin(self, out: _OutFile, ttype: int, etype: int,
                   size: int) -> None:
        out.write(bytes((_BINARY_OF[etype],)))
        out.write(_i32(size))

    def map_begin(self, out: _OutFile, ktype: int, vtype: int,
                  size: int) -> None:
        out.write(bytes((_BINARY_OF[ktype], _BINARY_OF[vtype])))
        out.write(_i32(size))


class _CompactWriter:
    """Emits the standard Compact dialect."""

    fmt = "compact"

    # -- message -------------------------------------------------------------
    def message(self, out: _OutFile, msg: _Message) -> None:
        out.write(b"\x82")
        # Compact message types are normally 5-bit shifted, but thriftpy2 and
        # Apache Thrift both encode ONEWAY as the raw value 4 (version 1),
        # i.e. 0x81 for ONEWAY, so reproduce that byte-for-byte.
        if msg.ttype == 4:
            out.write(bytes((0x80 | 1,)))
        else:
            out.write(bytes(((msg.ttype << 5) | 1,)))
        out.write_varint(msg.seqid)
        name = msg.name.encode("utf-8", "surrogateescape") if msg.name else b""
        out.write_varint(len(name))
        out.write(name)

    # -- structs -------------------------------------------------------------
    def begin_struct(self, out: _OutFile) -> None:
        out.fid_stack.append(out.last_fid)
        out.last_fid = 0

    def end_struct(self, out: _OutFile) -> None:
        out.last_fid = out.fid_stack.pop()

    def bool_field(self, out: _OutFile, fid: int, value: bool) -> None:
        self.field_header(out, 2, fid, value)

    def field_header(self, out: _OutFile, ttype: int, fid: int,
                     bool_value: Any = None) -> None:
        last = out.last_fid
        if ttype == 2:
            ctype = _C_TRUE if bool_value else _C_FALSE
        else:
            ctype = _COMPACT_OF[ttype]
        delta = fid - last
        if 0 < delta <= 15:
            out.write(bytes(((delta << 4) | ctype,)))
        else:
            out.write(bytes((ctype,)))
            out.write_varint(_zigzag(fid, 16))
        out.last_fid = fid

    def field_stop(self, out: _OutFile) -> None:
        out.write(b"\x00")

    # -- values --------------------------------------------------------------
    def bool_value(self, out: _OutFile, value: bool) -> None:
        out.write(b"\x01" if value else b"\x02")

    def int(self, out: _OutFile, ttype: int, raw: Any, bits: int,
            zigzag: bool = False, pos: int = 0) -> None:
        if ttype == 3:
            if zigzag:
                value = (raw >> 1) ^ -(raw & 1)
                if not -128 <= value <= 127:
                    raise _FrameError("integer_overflow", pos,
                                      "BYTE value out of range")
            else:
                value = struct.unpack("!b", raw)[0]
            out.write(struct.pack("!b", value))
            return
        if zigzag:
            value = (raw >> 1) ^ -(raw & 1)
        else:
            value = struct.unpack({16: "!h", 32: "!i", 64: "!q"}[bits], raw)[0]
        if bits == 64:
            encoded = ((value << 1) ^ (value >> 63)) & 0xFFFFFFFFFFFFFFFF
        elif bits == 32:
            encoded = ((value << 1) ^ (value >> 31)) & 0xFFFFFFFF
        else:
            encoded = ((value << 1) ^ (value >> 15)) & 0xFFFF
        out.write_varint(encoded)

    def double(self, out: _OutFile, raw: bytes, endian: str) -> None:
        if endian == "<":
            out.write(raw)
        else:
            out.write(raw[::-1])

    def string_prefix(self, out: _OutFile, length: int) -> None:
        out.write_varint(length)

    def list_begin(self, out: _OutFile, ttype: int, etype: int,
                   size: int) -> None:
        ctype = _COMPACT_OF[etype]
        if size <= 14:
            out.write(bytes(((size << 4) | (ctype & 0x0F),)))
        else:
            out.write(bytes((0xF0 | (ctype & 0x0F),)))
            out.write_varint(size)

    def map_begin(self, out: _OutFile, ktype: int, vtype: int,
                  size: int) -> None:
        if size == 0:
            out.write(b"\x00")
        else:
            out.write_varint(size)
            out.write(bytes(((_COMPACT_OF[ktype] << 4)
                             | (_COMPACT_OF[vtype] & 0x0F),)))


_COMMON = {"binary": _BinaryWriter(), "compact": _CompactWriter()}
_READERS = {"binary": _BinaryReader, "compact": _CompactReader}


def _writer_for(protocol: Optional[str]) -> Any:
    """Return the output writer for a protocol, or None for decode-only."""
    if protocol is None:
        return None
    return _COMMON[protocol]


def _parse_frame_body(reader_cls: Any, body: _BodyFile,
                      out: Optional[_OutFile],
                      out_fmt: Optional[str]) -> _Message:
    """Parse one complete message body, emitting output as it goes."""
    reader = reader_cls(body, out, out_fmt)
    msg = reader.read_message()
    reader.struct(1)
    if body.pos != body.size:
        raise _FrameError(
            "trailing_bytes", body.abs_pos(),
            "%d byte(s) remain after the parameter struct and its STOP"
            % (body.size - body.pos))
    return msg


class TapeTranscoder:
    """Iterate a tape, yielding one result per input frame.

    Construct through :func:`transcode_tape` or :func:`decode_tape`.
    The object is a one-shot iterator; call :meth:`close` (or use ``with``)
    to release the temporary output files.  Good outputs stay valid until
    then.
    """

    def __init__(self, fd: int, input_protocol: str,
                 output_protocol: Optional[str], *,
                 spool_dir: Optional[str] = None,
                 max_frame_size: int = MAX_FRAME_SIZE,
                 max_depth: int = MAX_DEPTH,
                 source: Any = None) -> None:
        self._fd = fd
        self._source_ref = source
        self.input_protocol = input_protocol
        self.output_protocol = output_protocol
        self.max_frame_size = max_frame_size
        self.max_depth = max_depth
        self._dir = tempfile.mkdtemp(prefix="thriftpy2-tape-", dir=spool_dir)
        self._src = _Source(fd)
        self._frame_index = 0
        self.max_depth = max_depth
        self._spool_path = os.path.join(self._dir, "frame.body")
        self._out_path = os.path.join(self._dir, "frame.out")
        self._outputs: list = []
        self._done = False
        self._closed = False
        self._current = None

    # -- lifecycle -----------------------------------------------------------
    def __iter__(self) -> "TapeTranscoder":
        return self

    def __enter__(self) -> "TapeTranscoder":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for output in self._outputs:
            output.close()
        self._outputs.clear()
        shutil.rmtree(self._dir, ignore_errors=True)

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    @property
    def frame_index(self) -> int:
        """Index of the most recently yielded frame (0 before the first)."""
        return self._frame_index

    # -- outer framing -------------------------------------------------------
    def _read_outer_header(self) -> Optional[int]:
        """Return the next body size, or None at a clean end of tape.

        Raises :class:`TapeError` if the outer framing itself is broken.
        """
        src = self._src
        hdr_pos = src.pos
        head = src.peek(4)
        if len(head) == 0:
            return None
        if len(head) < 4:
            raise TapeError(
                "outer frame length header is incomplete (%d of 4 bytes)"
                % len(head), position=src.pos,
                frame_index=self._frame_index + 1, category="outer_truncated")
        (size,) = struct.unpack("!i", head)
        if size < 0:
            raise TapeError(
                "outer frame length %d is not positive" % size,
                position=hdr_pos, frame_index=self._frame_index + 1,
                category="outer_length")
        if size == 0:
            raise TapeError(
                "outer frame length is zero", position=hdr_pos,
                frame_index=self._frame_index + 1, category="outer_length")
        if size > self.max_frame_size:
            raise TapeError(
                "outer frame length %d exceeds the %d byte limit"
                % (size, self.max_frame_size), position=hdr_pos,
                frame_index=self._frame_index + 1, category="outer_length")
        return size

    def _spool_body(self, size: int) -> None:
        """Copy ``size`` body bytes into the spool file, verifying presence.

        Opening the spool with ``"w+b"`` truncates it, so a shorter frame
        after a longer one is never padded with leftover bytes.
        """
        src = self._src
        src.take(4)  # consume the length header
        remaining = size
        with open(self._spool_path, "w+b") as spool:
            while remaining:
                chunk = src.peek(min(remaining, _READ_CHUNK))
                if not chunk:
                    raise TapeError(
                        "outer frame body is incomplete: %d of %d bytes "
                        "available" % (size - remaining, size),
                        position=src.pos, frame_index=self._frame_index + 1,
                        category="outer_truncated")
                spool.write(chunk)
                src.take(len(chunk))
                remaining -= len(chunk)

    # -- per-frame decode ----------------------------------------------------
    def _decode_frame(self, size: int, body_abs: int) -> Any:
        frame_index = self._frame_index
        reader_cls = _READERS[self.input_protocol]
        reader_max_depth[0] = self.max_depth
        out_path = self._out_path

        if self.output_protocol is None:
            body = _BodyFile(open(self._spool_path, "rb"), size, body_abs)
            try:
                msg = _parse_frame_body(reader_cls, body, None, None)
                return TranscodedFrame(
                    frame_index, body_abs - 4, size, msg.name, msg.ttype,
                    msg.seqid, None)
            finally:
                body.f.close()

        spool = open(self._spool_path, "rb")
        out_f = open(out_path, "w+b")
        try:
            body = _BodyFile(spool, size, body_abs)
            out_f.write(b"\x00" * 4)  # reserved outer length header
            out = _OutFile(out_f)
            try:
                msg = _parse_frame_body(reader_cls, body, out,
                                        self.output_protocol)
            except _FrameError:
                raise
            except (OSError, ValueError, struct.error) as exc:
                raise _FrameError("internal", body.abs_pos(),
                                  "failed to transcode frame: %s" % exc) \
                    from None
            out_f.seek(0)
            out_f.write(_i32(out.size))
            out_f.flush()
            out_f.close()
            out_f = None
            output = FrameOutput(out_path, out.size + 4, out.size, self)
            self._outputs.append(output)
            self._out_path = os.path.join(
                self._dir, "frame-%d.out" % (frame_index + 1))
            return TranscodedFrame(
                frame_index, body_abs - 4, size, msg.name, msg.ttype,
                msg.seqid, output)
        finally:
            spool.close()
            if out_f is not None:
                out_f.close()

    # -- iteration -----------------------------------------------------------
    def __next__(self) -> Any:
        if self._done or self._closed:
            raise StopIteration
        try:
            size = self._read_outer_header()
        except TapeError as exc:
            self._done = True
            return exc
        if size is None:
            self._done = True
            raise StopIteration
        frame_index = self._frame_index + 1
        body_abs = self._src.pos + 4
        try:
            self._spool_body(size)
        except TapeError as exc:
            self._done = True
            return exc
        self._frame_index = frame_index
        try:
            return self._decode_frame(size, body_abs)
        except _FrameError as exc:
            return FrameDiagnostic(
                frame_index, body_abs - 4, exc.position, exc.category,
                exc.reason)
        except _OuterTruncated as exc:
            # The spool file lied about its size: treat as an outer error.
            self._done = True
            return TapeError(str(exc), position=body_abs + size,
                             frame_index=frame_index,
                             category="outer_truncated")
        except MemoryError:
            return FrameDiagnostic(
                frame_index, body_abs - 4, body_abs,
                "resource_limit", "out of memory while transcoding frame")

    def results(self) -> Iterator[Any]:
        """Yield results until the tape ends or a fatal error is reported."""
        return iter(self)


def _open_source(source: Any) -> tuple:
    """Return ``(fd, keepalive)`` for a path, bytes, or readable object."""
    if isinstance(source, (bytes, bytearray, memoryview)):
        tmp = tempfile.TemporaryFile(prefix="thriftpy2-tape-src-")
        tmp.write(bytes(source))
        tmp.seek(0)
        return tmp.fileno(), tmp
    if isinstance(source, (str, os.PathLike)):
        return os.open(os.fspath(source), os.O_RDONLY), None
    fileno = getattr(source, "fileno", None)
    if fileno is not None:
        try:
            return fileno(), source
        except (OSError, ValueError, AttributeError):
            pass
    if hasattr(source, "read"):
        tmp = tempfile.TemporaryFile(prefix="thriftpy2-tape-src-")
        try:
            while True:
                chunk = source.read(_READ_CHUNK)
                if not chunk:
                    break
                tmp.write(chunk)
        finally:
            tmp.seek(0)
        return tmp.fileno(), tmp
    raise TypeError(
        "source must be a path, bytes or a file-like object, not %r"
        % (type(source).__name__,))


def _make(source: Any, input_protocol: Any, output_protocol: Any,
          decode_only: bool, spool_dir: Optional[str],
          max_frame_size: int, max_depth: int) -> TapeTranscoder:
    in_fmt = normalize_protocol(input_protocol)
    if decode_only:
        out_fmt = None
    else:
        if output_protocol is None:
            out_fmt = "compact" if in_fmt == "binary" else "binary"
        else:
            out_fmt = normalize_protocol(output_protocol)
            if out_fmt == in_fmt:
                raise ValueError(
                    "output protocol must differ from input protocol (%r)"
                    % out_fmt)
    if max_frame_size <= 0:
        raise ValueError("max_frame_size must be positive")
    if max_depth < 1:
        raise ValueError("max_depth must be at least 1")
    fd, keepalive = _open_source(source)
    try:
        return TapeTranscoder(
            fd, in_fmt, out_fmt, spool_dir=spool_dir,
            max_frame_size=max_frame_size, max_depth=max_depth,
            source=keepalive)
    except BaseException:
        if keepalive is None:
            os.close(fd)
        raise


def transcode_tape(source: Any, input_protocol: Any,
                   output_protocol: Any = None, *,
                   spool_dir: Optional[str] = None,
                   max_frame_size: int = MAX_FRAME_SIZE,
                   max_depth: int = MAX_DEPTH) -> TapeTranscoder:
    """Transcode a framed Thrift tape from one protocol to the other.

    ``source`` may be a path, ``bytes``, or a readable binary file object.
    ``input_protocol``/``output_protocol`` accept ``"binary"``/``"compact"``
    (or protocol classes).  When ``output_protocol`` is omitted it is the
    other protocol.  ``spool_dir`` selects where large frame bodies are
    temporarily spooled (default: the system temporary directory).

    Iterate the result to receive one :class:`TranscodedFrame`,
    :class:`FrameDiagnostic` or :class:`TapeError` per frame, in order.
    """
    return _make(source, input_protocol, output_protocol, False, spool_dir,
                 max_frame_size, max_depth)


def decode_tape(source: Any, input_protocol: Any, *,
                spool_dir: Optional[str] = None,
                max_frame_size: int = MAX_FRAME_SIZE,
                max_depth: int = MAX_DEPTH) -> TapeTranscoder:
    """Validate and describe a tape without producing transcoded output."""
    return _make(source, input_protocol, None, True, spool_dir,
                 max_frame_size, max_depth)
