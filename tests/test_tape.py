"""Tests for thriftpy2.tape: framed Thrift recording decoding/transcoding."""

import io
import math
import os
import struct
import subprocess
import sys
import textwrap

import pytest

from thriftpy2.tape import (
    MAX_DEPTH,
    MAX_FRAME_SIZE,
    FrameDiagnostic,
    TapeError,
    TranscodedFrame,
    decode_tape,
    normalize_protocol,
    transcode_tape,
)
from thriftpy2.thrift import TMessageType, TPayload, TType

try:
    from thriftpy2.protocol.binary import TBinaryProtocol
    from thriftpy2.protocol.compact import TCompactProtocol
except ImportError:  # pragma: no cover - cython build quirks
    pytest.skip("pure-python protocols unavailable", allow_module_level=True)


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

class Inner(TPayload):
    thrift_spec = {1: (TType.I16, "a", False)}
    default_spec = [("a", None)]


class Everything(TPayload):
    thrift_spec = {
        1: (TType.BOOL, "flag", False),
        2: (TType.BYTE, "byte", False),
        3: (TType.I16, "i16", False),
        4: (TType.I32, "i32", False),
        5: (TType.I64, "i64", False),
        6: (TType.DOUBLE, "double", False),
        7: (TType.STRING, "blob", False),
        8: (TType.LIST, "ints", (TType.I32, None), False),
        9: (TType.SET, "strings", (TType.STRING, None), False),
        10: (TType.MAP, "table", ((TType.I32, None),
                                  (TType.LIST, (TType.BYTE, None))), False),
        11: (TType.STRUCT, "inner", Inner, False),
        12: (TType.LIST, "inners", (TType.STRUCT, Inner), False),
    }
    default_spec = [(name, None) for _, name, *_ in thrift_spec.values()]


PROTOCOLS = {"binary": TBinaryProtocol, "compact": TCompactProtocol}
OTHER = {"binary": "compact", "compact": "binary"}


def encode_message(proto_name, obj, method="m", msg_type=TMessageType.CALL,
                   seqid=0, **kwargs):
    buf = io.BytesIO()
    proto = PROTOCOLS[proto_name](buf, **kwargs)
    proto.write_message_begin(method, msg_type, seqid)
    proto.write_struct(obj)
    proto.write_message_end()
    return buf.getvalue()


def frame(body, size=None):
    return struct.pack("!i", len(body) if size is None else size) + body


def tape_of(*bodies):
    return b"".join(frame(b) for b in bodies)


_OPEN = []


@pytest.fixture(autouse=True)
def _close_transcoders():
    yield
    while _OPEN:
        _OPEN.pop().close()


def run(source, *args, **kwargs):
    transcoder = transcode_tape(source, *args, **kwargs)
    _OPEN.append(transcoder)
    return list(transcoder)


def assert_same_message(data, proto_name, obj, method="m",
                        msg_type=TMessageType.CALL, seqid=0):
    """Read a framed output with an ordinary thriftpy2 reader and compare."""
    size, = struct.unpack("!i", data[:4])
    assert size == len(data) - 4
    proto = PROTOCOLS[proto_name](io.BytesIO(data[4:]),
                                  decode_response=False)
    name, got_type, got_seq = proto.read_message_begin()
    if isinstance(name, bytes):
        name = name.decode()
    assert (name, got_type, got_seq) == (method, msg_type, seqid)
    parsed = type(obj)()
    proto.read_struct(parsed)
    for field, (_, fname, *_rest) in type(obj).thrift_spec.items():
        want = getattr(obj, fname)
        got = getattr(parsed, fname)
        if isinstance(want, bytes):
            if isinstance(got, str):
                got = got.encode()
            assert got == want, fname
        elif isinstance(want, float):
            assert struct.pack("!d", got) == struct.pack("!d", want), fname
        else:
            assert got == want, fname
    return proto


# --------------------------------------------------------------------------
# round trips
# --------------------------------------------------------------------------

def sample(direction):
    obj = Everything(
        flag=True, byte=-7, i16=-300, i32=2 ** 31 - 1, i64=-2 ** 63,
        double=-0.0, blob=b"\xff\x00raw\x80", ints=[1, -2, 3],
        strings=[b"a", b"\x00"], table={1: [1, 2], -5: []},
        inner=Inner(a=9), inners=[Inner(a=1), Inner(a=2)])
    msg_type = TMessageType.CALL if direction == "binary" else \
        TMessageType.ONEWAY
    body = encode_message(direction, obj, method="svc.call", seqid=123,
                          msg_type=msg_type)
    return obj, msg_type, body


@pytest.mark.parametrize("direction", ["binary", "compact"])
def test_every_type_round_trips(direction):
    obj, msg_type, body = sample(direction)
    results = run(tape_of(body), direction)
    assert len(results) == 1
    result = results[0]
    assert isinstance(result, TranscodedFrame)
    assert result.frame_index == 1
    assert result.method_name == "svc.call"
    assert result.message_type == msg_type
    assert result.seqid == 123
    assert_same_message(result.output.read(), OTHER[direction], obj,
                        method="svc.call", msg_type=msg_type, seqid=123)


def test_output_protocol_can_be_explicit():
    obj = Everything(flag=False, blob=b"x")
    body = encode_message("binary", obj)
    results = run(tape_of(body), "binary", "compact")
    assert isinstance(results[0], TranscodedFrame)
    assert results[0].output.size == len(frame(
        encode_message("compact", obj)))


def test_same_protocol_is_rejected():
    with pytest.raises(ValueError):
        transcode_tape(b"", "binary", "binary")


def test_unknown_fields_are_preserved_byte_exactly():
    # A hand-built Binary struct with fields unknown to any IDL, including a
    # nested struct and a map with unusual types.
    inner = (b"\x0a\x00\x2a" + struct.pack("!q", 42) + b"\x00")
    struct_bytes = (
        b"\x02\x00\x01\x01"                       # bool field 1 = true
        + b"\x0c\x00\x02" + inner                 # struct field 2
        + b"\x0d\x00\x03\x06\x0b" + struct.pack("!i", 1)  # map<i16,string>
        + struct.pack("!h", 7) + struct.pack("!i", 3) + b"abc"
        + b"\x00")
    body = (struct.pack("!I", 0x80010000 | 1) + struct.pack("!i", 4)
            + b"name" + struct.pack("!i", 5) + struct_bytes)
    result = run(tape_of(body), "binary")[0]
    assert isinstance(result, TranscodedFrame)

    output = result.output.read()[4:]
    proto = TCompactProtocol(io.BytesIO(output), decode_response=False)
    name, mtype, seq = proto.read_message_begin()
    assert (name.decode(), mtype, seq) == ("name", 1, 5)
    proto._read_struct_begin()
    _, ftype, fid = proto._read_field_begin()
    assert (ftype, fid) == (TType.BOOL, 1)
    assert proto._read_bool() is True
    _, ftype, fid = proto._read_field_begin()
    assert (ftype, fid) == (TType.STRUCT, 2)
    # Walk the unknown struct with the stock compact reader.
    nested = {}
    proto._read_struct_begin()
    _, ftype, fid = proto._read_field_begin()
    assert (ftype, fid) == (TType.I64, 42)
    nested[42] = proto._read_val(TType.I64)
    _, ftype, fid = proto._read_field_begin()
    assert ftype == TType.STOP
    proto._read_struct_end()
    assert nested == {42: 42}
    _, ftype, fid = proto._read_field_begin()
    assert (ftype, fid) == (TType.MAP, 3)
    ktype, vtype, size = proto._read_map_begin()
    assert (ktype, vtype, size) == (TType.I16, TType.BINARY, 1)
    assert proto._read_val(TType.I16) == 7
    assert proto._read_val(TType.STRING) == b"abc"
    _, ftype, fid = proto._read_field_begin()
    assert ftype == TType.STOP
    proto._read_struct_end()


def test_non_utf8_method_name_and_raw_string_survive():
    # Method names are UTF-8 text ("m\xff" is the two-byte UTF-8 name
    # b"m\xc3\xbf"); the payload string is raw bytes and need not be UTF-8.
    obj = Everything(blob=b"\xc3\x28")
    body = encode_message("binary", obj, method="m\xff")
    result = run(tape_of(body), "binary")[0]
    assert isinstance(result, TranscodedFrame)
    assert result.method_name == "m\xff"
    data = result.output.read()[4:]
    proto = TCompactProtocol(io.BytesIO(data), decode_response=False)
    name = proto.read_message_begin()[0]
    if isinstance(name, bytes):
        name = name.decode("utf-8", "surrogateescape")
    assert name == "m\xff"
    _, ftype, fid = proto._read_field_begin()
    assert (ftype, fid) == (TType.BINARY, 7)
    assert proto._read_val(TType.BINARY) == b"\xc3\x28"


def test_string_binary_types_are_interchangeable():
    struct_bytes = b"\x0b\x00\x01" + struct.pack("!i", 2) + b"\xfe\xff\x00"
    body = (struct.pack("!I", 0x80010001) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + struct_bytes)
    results = run(tape_of(body), "binary")
    assert isinstance(results[0], TranscodedFrame)


def test_doubles_keep_all_bits():
    values = [0.0, -0.0, float("inf"), float("-inf"), float("nan"),
              5e-324, -1.7976931348623157e308]
    for direction in PROTOCOLS:
        for value in values:
            obj = Everything(flag=False, double=value)
            body = encode_message(direction, obj)
            result = run(tape_of(body), direction)[0]
            data = result.output.read()[4:]
            proto = PROTOCOLS[OTHER[direction]](io.BytesIO(data),
                                                decode_response=False)
            proto.read_message_begin()
            parsed = Everything()
            proto.read_struct(parsed)
            assert struct.pack("!d", parsed.double) == \
                struct.pack("!d", value), (direction, value)


def test_empty_map_stays_empty():
    struct_bytes = (b"\x0d\x00\x01\x02\x03" + struct.pack("!i", 0)
                    + b"\x00")
    body = (struct.pack("!I", 0x80010000 | 1) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + struct_bytes)
    result = run(tape_of(body), "binary")[0]
    data = result.output.read()[4:]
    proto = TCompactProtocol(io.BytesIO(data), decode_response=False)
    proto.read_message_begin()
    _, ftype, fid = proto._read_field_begin()
    assert (ftype, fid) == (TType.MAP, 1)
    # An empty Compact map carries no key/value type nibbles; stock readers
    # decode the zero marker as type 0 with size 0, which is still empty.
    assert proto._read_map_begin() == (0, 0, 0)


def test_field_and_entry_order_is_preserved():
    # Out-of-order field ids (5 then 1) and unsorted list entries.
    struct_bytes = (b"\x08\x00\x05" + struct.pack("!i", 1)
                    + b"\x08\x00\x01" + struct.pack("!i", 2)
                    + b"\x0f\x00\x02\x08" + struct.pack("!i", 3)
                    + struct.pack("!iii", 3, 1, 2)
                    + b"\x00")
    body = (struct.pack("!I", 0x80010000 | 1) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + struct_bytes)
    result = run(tape_of(body), "binary")[0]
    data = result.output.read()[4:]
    proto = TCompactProtocol(io.BytesIO(data))
    proto.read_message_begin()
    order = []
    proto._read_struct_begin()
    while True:
        _, ftype, fid = proto._read_field_begin()
        if ftype == TType.STOP:
            break
        order.append(fid)
        proto.skip(ftype)
    assert order == [5, 1, 2]


# --------------------------------------------------------------------------
# per-frame diagnostics
# --------------------------------------------------------------------------

def test_good_bad_good_frames_are_reported_in_order():
    good = encode_message("binary", Everything(blob=b"x"), method="one")
    bad = good[:-1]                      # drop the STOP byte
    after = encode_message("binary", Everything(blob=b"y"), method="three")
    results = run(tape_of(good, bad, after), "binary")

    assert [type(r) for r in results] == [
        TranscodedFrame, FrameDiagnostic, TranscodedFrame]
    assert results[0].method_name == "one"
    assert results[2].method_name == "three"
    diag = results[1]
    assert diag.frame_index == 2
    assert diag.category == "missing_stop"
    assert diag.position == diag.frame_offset + 4 + len(bad)
    assert "STOP" in diag.reason
    assert results[1].fatal is False


def test_bad_frame_produces_no_output():
    good = encode_message("binary", Everything(blob=b"x"))
    results = run(frame(good), "binary")
    assert isinstance(results[0], TranscodedFrame)
    good_output = results[0].output
    assert good_output.read()[:4] == struct.pack("!i", good_output.size - 4)

    # A malformed frame never yields a TranscodedFrame or a partial output.
    bad_results = run(tape_of(good[:-1]), "binary")
    assert len(bad_results) == 1
    assert isinstance(bad_results[0], FrameDiagnostic)
    # The neighbouring good output remains valid.
    assert good_output.read()


def test_trailing_bytes_after_stop_is_a_diagnostic():
    body = encode_message("binary", Everything(blob=b"x"))
    result = run(frame(body + b"\x00\x01"), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "trailing_bytes"
    assert "remain" in result.reason


def test_invalid_message_type_is_a_diagnostic():
    body = encode_message("binary", Everything(), msg_type=2)
    result = run(frame(body), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_message_type"
    # The error position points at the message header (after the 4-byte
    # outer frame length).
    assert result.position == 4
    assert result.frame_offset == 0


def test_bad_binary_version_is_a_diagnostic():
    # A negative first word that is not VERSION_1 is rejected as a header.
    body = struct.pack("!I", 0x80020001) + b"rest-of-body"
    result = run(frame(body), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_message_header"
    assert result.position == 4

    # A non-negative first word is an unversioned method-name length, so this
    # particular value is only a header error when the name cannot fit, which
    # is reported as truncation rather than a version error.
    result = run(frame(struct.pack("!i", 0x40000000) + b"rest"), "binary")[0]
    assert result.category == "truncated"


def test_negative_seqid_is_a_diagnostic():
    body = (struct.pack("!I", 0x80010001) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", -3) + b"\x00")
    result = run(frame(body), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_seqid"


def test_negative_length_is_a_diagnostic():
    body = (struct.pack("!I", 0x80010001) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + b"\x0b\x00\x01" + struct.pack("!i", -9)
            + b"\x00")
    result = run(frame(body), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_length"


def test_inner_value_past_frame_end_points_at_frame_end():
    body = (struct.pack("!I", 0x80010001) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + b"\x0b\x00\x01"
            + struct.pack("!i", 1000) + b"abc")
    result = run(frame(body), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "truncated"
    assert result.position == result.frame_offset + 4 + len(body)


def test_invalid_inner_type_is_a_diagnostic():
    body = (struct.pack("!I", 0x80010001) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + b"\x63\x00\x01\x00")
    result = run(frame(body), "binary")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_type"
    assert result.position == result.frame_offset + 4 + 4 + 4 + 1 + 4


@pytest.mark.parametrize("category", ["integer_overflow", "invalid_bool",
                                      "invalid_type", "missing_stop"])
def test_compact_errors_are_diagnostics(category):
    header = b"\x82\x21\x00\x01m"
    bodies = {
        # i32 field whose varint exceeds 32 bits
        "integer_overflow": header + b"\x15" + b"\xff\xff\xff\xff\xff\x01"
                            + b"\x00",
        # list<bool> whose element byte is neither TRUE (1) nor FALSE (2)
        "invalid_bool": (b"\x82\x21\x00\x01m" + b"\x19\x11" + b"\x07"
                         + b"\x00"),
        # unknown compact field type
        "invalid_type": header + b"\x1d\x00",
        # field present but no STOP before the frame ends
        "missing_stop": header + b"\x11",
    }
    result = run(frame(bodies[category]), "compact")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == category


def test_compact_sequence_id_overflow_is_a_diagnostic():
    body = b"\x82\x21" + b"\xff\xff\xff\xff\xff\x01" + b"\x01m\x00"
    result = run(frame(body), "compact")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "integer_overflow"
    # Points at the byte that pushes the varint past 32 bits:
    # 4-byte outer header + 2-byte message header + the sixth varint byte.
    assert result.position == 11
    assert result.frame_offset == 0


def test_compact_bad_protocol_id_and_version_are_diagnostics():
    result = run(frame(b"\x83\x21\x00\x01m\x00"), "compact")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_message_header"
    # 0x61 has version 1 but type 3 (EXCEPTION), which is not CALL/ONEWAY.
    result = run(frame(b"\x82\x61\x00\x01m\x00"), "compact")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_message_type"
    # A byte with a version other than 1 is a header error.
    result = run(frame(b"\x82\x62\x00\x01m\x00"), "compact")[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "invalid_message_header"


# --------------------------------------------------------------------------
# nesting limits
# --------------------------------------------------------------------------

def nested_binary(depth, elements=False):
    """A CALL body whose root struct nests ``depth`` struct levels."""
    value = b"\x00"
    for _ in range(depth - 1):
        value = b"\x0c\x00\x01" + value + b"\x00"
    return (struct.pack("!I", 0x80010001) + struct.pack("!i", 1) + b"m"
            + struct.pack("!i", 0) + value)


def nested_compact(depth):
    value = b"\x00"
    for _ in range(depth - 1):
        value = b"\x1c" + value + b"\x00"
    return b"\x82\x21\x00\x01m" + value


@pytest.mark.parametrize("direction", ["binary", "compact"])
def test_depth_at_limit_is_accepted(direction):
    body = nested_binary(MAX_DEPTH) if direction == "binary" else \
        nested_compact(MAX_DEPTH)
    result = run(frame(body), direction)[0]
    assert isinstance(result, TranscodedFrame)


@pytest.mark.parametrize("direction", ["binary", "compact"])
def test_depth_past_limit_is_a_diagnostic(direction):
    body = nested_binary(MAX_DEPTH + 1) if direction == "binary" else \
        nested_compact(MAX_DEPTH + 1)
    result = run(frame(body), direction)[0]
    assert isinstance(result, FrameDiagnostic)
    assert result.category == "depth_exceeded"


# --------------------------------------------------------------------------
# outer framing errors
# --------------------------------------------------------------------------

def kinds(results):
    return [type(r).__name__ for r in results]


def test_negative_outer_length_is_fatal():
    results = run(struct.pack("!i", -1), "binary")
    assert kinds(results) == ["TapeError"]
    assert results[0].category == "outer_length"
    assert results[0].position == 0
    assert results[0].frame_index == 1


def test_zero_outer_length_is_fatal():
    result = run(struct.pack("!i", 0), "binary")[0]
    assert isinstance(result, TapeError)
    assert result.category == "outer_length"


def test_oversized_outer_length_is_fatal():
    result = run(struct.pack("!i", MAX_FRAME_SIZE + 1), "binary")[0]
    assert isinstance(result, TapeError)
    assert result.category == "outer_length"


def test_incomplete_outer_header_is_fatal():
    result = run(b"\x00\x00", "binary")[0]
    assert isinstance(result, TapeError)
    assert result.category == "outer_truncated"


def test_incomplete_outer_body_is_fatal_and_keeps_earlier_frames():
    good = encode_message("binary", Everything(blob=b"x"))
    source = frame(good) + struct.pack("!i", 100) + b"12345"
    results = run(source, "binary")
    assert kinds(results) == ["TranscodedFrame", "TapeError"]
    assert isinstance(results[0], TranscodedFrame)
    assert results[1].category == "outer_truncated"
    assert results[1].position == len(frame(good)) + 4 + 5


def test_tape_error_ends_the_tape():
    good = encode_message("binary", Everything(blob=b"x"))
    source = frame(good) + struct.pack("!i", -1) + frame(good)
    results = run(source, "binary")
    assert kinds(results) == ["TranscodedFrame", "TapeError"]


# --------------------------------------------------------------------------
# incremental error position and frame indexing
# --------------------------------------------------------------------------

def test_frame_positions_are_absolute():
    bodies = [encode_message("binary", Everything(blob=b"a")),
              encode_message("binary", Everything(blob=b"bb"))]
    results = run(tape_of(*bodies), "binary")
    assert results[0].frame_offset == 0
    assert results[1].frame_offset == len(frame(bodies[0]))


def test_two_complete_frames_both_read():
    bodies = [encode_message("binary", Everything(blob=n), method=n.decode())
              for n in (b"a", b"b")]
    results = run(tape_of(*bodies), "binary")
    assert [r.method_name for r in results] == ["a", "b"]
    assert [r.frame_index for r in results] == [1, 2]


# --------------------------------------------------------------------------
# API behaviour
# --------------------------------------------------------------------------

def test_decode_tape_validates_without_output():
    body = encode_message("compact", Everything(blob=b"x"))
    results = run_decode(tape_of(body), "compact")
    assert isinstance(results[0], TranscodedFrame)
    assert results[0].output is None


def run_decode(source, *args, **kwargs):
    transcoder = decode_tape(source, *args, **kwargs)
    _OPEN.append(transcoder)
    return list(transcoder)


def test_decoder_is_reusable_and_independent():
    good = tape_of(encode_message("binary", Everything(blob=b"x")))
    bad = struct.pack("!i", -5)
    for _ in range(3):
        assert isinstance(run(good, "binary")[0], TranscodedFrame)
        assert isinstance(run(bad, "binary")[0], TapeError)
        assert isinstance(run(good, "binary")[0], TranscodedFrame)


def test_source_forms(tmp_path):
    good = tape_of(encode_message("binary", Everything(blob=b"x")))
    path = tmp_path / "tape.bin"
    path.write_bytes(good)
    for source in (good, str(path), open(path, "rb")):
        results = run(source, "binary")
        assert isinstance(results[0], TranscodedFrame)


def test_empty_tape_yields_nothing():
    assert run(b"", "binary") == []


def test_frame_output_chunks_and_write_to():
    many = Everything(blob=b"z" * 5000)
    body = encode_message("binary", many)
    result = run(tape_of(body), "binary")[0]
    data = result.output.read()
    assert b"".join(result.output.iter_chunks(17)) == data
    sink = io.BytesIO()
    assert result.output.write_to(sink) == len(data)
    assert sink.getvalue() == data
    assert len(result.output) == len(data)


def test_normalize_protocol():
    assert normalize_protocol("BINARY") == "binary"
    assert normalize_protocol("compact") == "compact"
    assert normalize_protocol(TCompactProtocol) == "compact"
    assert normalize_protocol(TBinaryProtocol) == "binary"
    with pytest.raises(ValueError):
        normalize_protocol("json")


# --------------------------------------------------------------------------
# resource usage (Linux only)
# --------------------------------------------------------------------------

def test_large_frame_peak_rss(tmp_path):
    """A 128 MiB payload must transcode within a 96 MiB RSS bound."""
    if not sys.platform.startswith("linux"):
        pytest.skip("RLIMIT_AS/RSS measurement is Linux specific")
    payload = 128 * 1024 * 1024
    tape_path = tmp_path / "large.tape"
    with open(tape_path, "wb") as f:
        small = encode_message("binary", Everything(blob=b"hello"))
        f.write(frame(small))
        head = (struct.pack("!I", 0x80010001) + struct.pack("!i", 3)
                + b"big" + struct.pack("!i", 42)
                + b"\x0b\x00\x01" + struct.pack("!i", payload))
        tail = b"\x00"
        f.write(struct.pack("!i", len(head) + payload + len(tail)))
        f.write(head)
        block = b"\x5a" * (1024 * 1024)
        for _ in range(payload // len(block)):
            f.write(block)
        f.write(tail)
        bad = (struct.pack("!I", 0x80010001) + struct.pack("!i", 2)
               + b"xx" + struct.pack("!i", 43)
               + b"\x0b\x00\x01" + struct.pack("!i", 16) + b"q" * 16)
        f.write(frame(bad))
        after = encode_message("binary", Everything(blob=b"ok"))
        f.write(frame(after))

    script = textwrap.dedent("""
        import resource, sys, site
        sys.path.insert(0, %r)
        for _p in site.getsitepackages() + [site.getusersitepackages()]:
            if _p not in sys.path:
                sys.path.append(_p)
        from thriftpy2.tape import transcode_tape, FrameDiagnostic
        seen = []
        with transcode_tape(%r, "binary", "compact") as t:
            for result in t:
                seen.append(type(result).__name__)
                if result.__class__.__name__ == "TranscodedFrame":
                    # Stream the output to /dev/null without materialising it.
                    for _ in result.output.iter_chunks():
                        pass
        print(seen)
        print(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        print(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    """) % (os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            str(tape_path))
    proc = subprocess.run([sys.executable, "-I", "-c", script],
                          capture_output=True, text=True, timeout=600)
    assert proc.returncode == 0, proc.stderr
    lines = proc.stdout.strip().splitlines()
    assert lines[0] == ("['TranscodedFrame', 'TranscodedFrame', "
                        "'FrameDiagnostic', 'TranscodedFrame']")
    self_rss = int(lines[1])
    child_rss = int(lines[2])
    assert max(self_rss, child_rss) <= 96 * 1024
