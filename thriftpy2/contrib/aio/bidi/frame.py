"""Strict, frame-bounded Binary protocol decoding for bidi sessions.

Standard Thrift decoding in thriftpy2 reads from an unbounded stream, so a
negative container length, a field that runs past the end of its frame or a
missing STOP byte either raise low level :class:`struct.error` /
:class:`EOFError` or silently consume bytes belonging to the next message.

The readers in this module operate on a single, already-framed payload and
validate every length against the remaining frame bytes.  Any structural
violation raises :class:`~thriftpy2.protocol.exc.TProtocolException`, which
the session turns into a protocol error for the responsible call.
"""

import struct
from io import BytesIO

from thriftpy2.protocol import binary as binproto
from thriftpy2.protocol.binary import (
    DEFAULT_MAX_DEPTH,
    TYPE_MASK,
    VERSION_1,
    VERSION_MASK,
    check_depth,
    unpack_i8,
    unpack_i16,
    unpack_i32,
    unpack_i64,
    unpack_double,
    write_message_begin,
    write_val,
)
from thriftpy2.protocol.exc import TProtocolException
from thriftpy2.thrift import TMessageType, TType

BIN_TYPES = (TType.STRING, TType.BINARY)


class FrameReader(object):
    """Read exactly one framed payload, refusing to read beyond its end."""

    def __init__(self, payload):
        self._buf = BytesIO(payload)
        self._remaining = len(payload)
        self.frame_size = len(payload)

    def remaining(self):
        return self._remaining

    def tell(self):
        return self._buf.tell()

    def read(self, sz):
        if sz < 0:
            raise TProtocolException(
                TProtocolException.NEGATIVE_SIZE,
                "negative read size %d" % sz)
        if sz > self._remaining:
            raise TProtocolException(
                TProtocolException.INVALID_DATA,
                "frame truncated: needed %d bytes, only %d left"
                % (sz, self._remaining))
        data = self._buf.read(sz)
        if len(data) != sz:
            # Defensive: BytesIO normally returns short reads only at EOF,
            # which the check above already covers.
            raise TProtocolException(
                TProtocolException.INVALID_DATA,
                "frame truncated at offset %d" % self.tell())
        self._remaining -= sz
        return data

    def read_all_consumed(self):
        """Ensure no trailing bytes remain after a complete message."""
        if self._remaining != 0:
            raise TProtocolException(
                TProtocolException.INVALID_DATA,
                "got %d trailing byte(s) after end of struct"
                % self._remaining)


def _protocol_error(message, ttype=TProtocolException.INVALID_DATA):
    return TProtocolException(ttype, message)


def read_message_begin(reader, strict=True):
    sz = unpack_i32(reader.read(4))
    if sz < 0:
        version = sz & VERSION_MASK
        if version != VERSION_1:
            raise TProtocolException(
                type=TProtocolException.BAD_VERSION,
                message='Bad version in read_message_begin: %d' % sz)
        name_sz = unpack_i32(reader.read(4))
        if name_sz < 0:
            raise TProtocolException(
                TProtocolException.NEGATIVE_SIZE,
                "negative message name length %d" % name_sz)
        try:
            name = reader.read(name_sz).decode('utf-8')
        except UnicodeDecodeError as e:
            raise _protocol_error(
                "invalid utf-8 in message name: %s" % e)
        type_ = sz & TYPE_MASK
    else:
        if strict:
            raise TProtocolException(type=TProtocolException.BAD_VERSION,
                                     message='No protocol version header')
        try:
            name = reader.read(sz).decode('utf-8')
        except UnicodeDecodeError as e:
            raise _protocol_error(
                "invalid utf-8 in message name: %s" % e)
        type_ = unpack_i8(reader.read(1))

    seqid = unpack_i32(reader.read(4))
    return name, type_, seqid


def read_field_begin(reader):
    f_type = unpack_i8(reader.read(1))
    if f_type == TType.STOP:
        return f_type, 0
    return f_type, unpack_i16(reader.read(2))


def read_list_begin(reader):
    e_type = unpack_i8(reader.read(1))
    sz = unpack_i32(reader.read(4))
    if sz < 0:
        raise TProtocolException(
            TProtocolException.NEGATIVE_SIZE,
            "negative list/set length %d" % sz)
    return e_type, sz


def read_map_begin(reader):
    k_type = unpack_i8(reader.read(1))
    v_type = unpack_i8(reader.read(1))
    sz = unpack_i32(reader.read(4))
    if sz < 0:
        raise TProtocolException(
            TProtocolException.NEGATIVE_SIZE,
            "negative map length %d" % sz)
    return k_type, v_type, sz


def skip(reader, ftype, budget=DEFAULT_MAX_DEPTH):
    """Skip a value of *ftype*, validating all lengths against the frame."""
    if ftype == TType.BOOL or ftype == TType.BYTE:
        reader.read(1)
    elif ftype == TType.I16:
        reader.read(2)
    elif ftype == TType.I32:
        reader.read(4)
    elif ftype == TType.I64:
        reader.read(8)
    elif ftype == TType.DOUBLE:
        reader.read(8)
    elif ftype in BIN_TYPES:
        size = unpack_i32(reader.read(4))
        if size < 0:
            raise TProtocolException(
                TProtocolException.NEGATIVE_SIZE,
                "negative binary/string length %d while skipping" % size)
        reader.read(size)
    elif ftype == TType.SET or ftype == TType.LIST:
        check_depth(budget, " while skipping a Thrift container")
        v_type, sz = read_list_begin(reader)
        for _ in range(sz):
            skip(reader, v_type, budget - 1)
    elif ftype == TType.MAP:
        check_depth(budget, " while skipping a Thrift container")
        k_type, v_type, sz = read_map_begin(reader)
        for _ in range(sz):
            skip(reader, k_type, budget - 1)
            skip(reader, v_type, budget - 1)
    elif ftype == TType.STRUCT:
        check_depth(budget, " while skipping a Thrift struct")
        while True:
            f_type, _fid = read_field_begin(reader)
            if f_type == TType.STOP:
                break
            skip(reader, f_type, budget - 1)
    else:
        raise TProtocolException(
            TProtocolException.INVALID_DATA,
            "Invalid type %d while skipping a Thrift value" % ftype)


def read_val(reader, ttype, spec=None, decode_response=True,
             strict_decode=False, budget=DEFAULT_MAX_DEPTH):
    if ttype == TType.BOOL:
        return bool(unpack_i8(reader.read(1)))

    if ttype == TType.BYTE:
        return unpack_i8(reader.read(1))

    if ttype == TType.I16:
        return unpack_i16(reader.read(2))

    if ttype == TType.I32:
        return unpack_i32(reader.read(4))

    if ttype == TType.I64:
        return unpack_i64(reader.read(8))

    if ttype == TType.DOUBLE:
        return unpack_double(reader.read(8))

    if ttype == TType.BINARY:
        sz = unpack_i32(reader.read(4))
        if sz < 0:
            raise TProtocolException(
                TProtocolException.NEGATIVE_SIZE,
                "negative binary length %d" % sz)
        return reader.read(sz)

    if ttype == TType.STRING:
        sz = unpack_i32(reader.read(4))
        if sz < 0:
            raise TProtocolException(
                TProtocolException.NEGATIVE_SIZE,
                "negative string length %d" % sz)
        byte_payload = reader.read(sz)
        if decode_response:
            try:
                return byte_payload.decode('utf-8')
            except UnicodeDecodeError:
                if strict_decode:
                    raise
        return byte_payload

    if ttype == TType.SET or ttype == TType.LIST:
        if isinstance(spec, tuple):
            v_type, v_spec = spec[0], spec[1]
        else:
            v_type, v_spec = spec, None

        check_depth(budget, " while reading a Thrift container")
        budget -= 1
        result = []
        r_type, sz = read_list_begin(reader)
        if (r_type != v_type
                and not (r_type in BIN_TYPES and v_type in BIN_TYPES)):
            for _ in range(sz):
                skip(reader, r_type, budget)
            return []

        for _ in range(sz):
            result.append(
                read_val(reader, v_type, v_spec, decode_response,
                         strict_decode, budget))
        return result

    if ttype == TType.MAP:
        if isinstance(spec[0], int):
            k_type = spec[0]
            k_spec = None
        else:
            k_type, k_spec = spec[0]

        if isinstance(spec[1], int):
            v_type = spec[1]
            v_spec = None
        else:
            v_type, v_spec = spec[1]

        check_depth(budget, " while reading a Thrift container")
        budget -= 1
        result = {}
        sk_type, sv_type, sz = read_map_begin(reader)
        if sk_type in BIN_TYPES:
            sk_type = k_type
        if sv_type in BIN_TYPES:
            sv_type = v_type
        if sk_type != k_type or sv_type != v_type:
            for _ in range(sz):
                skip(reader, sk_type, budget)
                skip(reader, sv_type, budget)
            return {}

        for _ in range(sz):
            k_val = read_val(reader, k_type, k_spec, decode_response,
                             strict_decode, budget)
            v_val = read_val(reader, v_type, v_spec, decode_response,
                             strict_decode, budget)
            result[k_val] = v_val
        return result

    if ttype == TType.STRUCT:
        obj = spec()
        read_struct(reader, obj, decode_response, strict_decode, budget)
        return obj

    raise TProtocolException(
        TProtocolException.INVALID_DATA,
        "unknown ttype %d" % ttype)


def read_struct(reader, obj, decode_response=True, strict_decode=False,
                budget=DEFAULT_MAX_DEPTH):
    check_depth(budget, " while reading a Thrift struct")
    budget -= 1
    while True:
        f_type, fid = read_field_begin(reader)
        if f_type == TType.STOP:
            break

        if fid not in obj.thrift_spec:
            # Unknown fields must still be structurally valid: corruption
            # hidden in an IDL-undefined field is a protocol error.
            skip(reader, f_type, budget)
            continue

        if len(obj.thrift_spec[fid]) == 3:
            sf_type, f_name, _f_req = obj.thrift_spec[fid]
            f_container_spec = None
        else:
            sf_type, f_name, f_container_spec, _f_req = \
                obj.thrift_spec[fid]

        if f_type != sf_type:
            if f_type in BIN_TYPES:
                f_type = sf_type
            else:
                skip(reader, f_type, budget)
                continue

        setattr(obj, f_name,
                read_val(reader, f_type, f_container_spec, decode_response,
                         strict_decode, budget))


def encode_message(name, msg_type, seqid, payload_obj):
    """Serialize one strict Binary message into a single framed byte string."""
    out = BytesIO()
    write_message_begin(out, name, msg_type, seqid)
    write_val(out, TType.STRUCT, payload_obj)
    body = out.getvalue()
    return struct.pack("!i", len(body)) + body


def decode_frame(payload, strict_read=True, max_depth=DEFAULT_MAX_DEPTH):
    """Decode message header + body struct from one frame.

    Returns ``(name, msg_type, seqid, reader)`` where *reader* is positioned
    right after the message header, ready to read the argument/result struct.
    Raises :class:`TProtocolException` on any structural violation, including
    trailing bytes.
    """
    reader = FrameReader(payload)
    name, msg_type, seqid = read_message_begin(reader, strict=strict_read)
    return name, msg_type, seqid, reader


def read_body_struct(reader, obj, max_depth=DEFAULT_MAX_DEPTH):
    read_struct(reader, obj, budget=max_depth)
    reader.read_all_consumed()


def is_valid_message_type(msg_type):
    return msg_type in (TMessageType.CALL, TMessageType.REPLY,
                        TMessageType.EXCEPTION, TMessageType.ONEWAY)


# Re-exported for callers that want identical packing helpers.
pack_i32 = binproto.pack_i32
