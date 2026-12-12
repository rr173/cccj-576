"""Strict frame decoder unit tests.

These exercise the requirement that every structural defect inside a frame
must surface as an explicit TProtocolException, even when the corruption is
hidden in a field the IDL does not define, and even when the outer framing
and message header are intact.
"""
import struct

import pytest
import thriftpy2
from thriftpy2.protocol.exc import TProtocolException
from thriftpy2.thrift import TMessageType, TType

from thriftpy2.contrib.aio.bidi.frame import (
    FrameReader,
    decode_frame,
    encode_message,
    read_body_struct,
)

idl = thriftpy2.load("/workspace/tests/bidi_device.thrift",
                     module_name="bidi_device_frame_thrift")


def _frame(body):
    return struct.pack("!i", len(body)) + body


def _msg_header(name, mtype, seqid=1):
    nb = name.encode()
    return (struct.pack("!i", -2147418112 | mtype)
            + struct.pack("!i", len(nb)) + nb
            + struct.pack("!i", seqid))


def test_decode_valid_request():
    args = idl.DeviceService.start_args(session_id="abc")
    raw = encode_message("start", TMessageType.CALL, 7, args)
    payload = raw[4:]
    name, mtype, seqid, reader = decode_frame(payload)
    assert (name, mtype, seqid) == ("start", TMessageType.CALL, 7)
    obj = idl.DeviceService.start_args()
    read_body_struct(reader, obj)
    assert obj.session_id == "abc"


def test_bad_version_header_raises():
    # Correct outer frame, but the message header has a bogus version.
    body = struct.pack("!i", 0x12340001) + struct.pack("!i", 2) + b"ab" \
        + struct.pack("!i", 1)
    with pytest.raises(TProtocolException) as ei:
        decode_frame(body)
    assert ei.value.type == TProtocolException.BAD_VERSION


def test_negative_container_length_in_known_field():
    # start_args has one string field id 1. Build a struct whose string
    # length is negative.
    body = (_msg_header("start", TMessageType.CALL)
            + struct.pack("!bh", TType.STRING, 1)
            + struct.pack("!i", -5)
            + b"\x00")  # STOP
    with pytest.raises(TProtocolException) as ei:
        _, _, _, reader = decode_frame(body)
        read_body_struct(reader, idl.DeviceService.start_args())
    assert ei.value.type == TProtocolException.NEGATIVE_SIZE


def test_nested_field_runs_past_frame_end():
    # list<i32> declared longer than the bytes actually present.
    body = (_msg_header("read", TMessageType.CALL)
            + struct.pack("!bh", TType.LIST, 1)
            + struct.pack("!bi", TType.I32, 100)  # element type, 100 items
            + struct.pack("!i", 5)               # only partial data
            + b"\x00")
    with pytest.raises(TProtocolException) as ei:
        _, _, _, reader = decode_frame(body)
        read_body_struct(reader, idl.DeviceService.read_args())
    assert ei.value.type == TProtocolException.INVALID_DATA
    assert "truncated" in str(ei.value)


def test_missing_stop_byte():
    # A struct that ends (frame exhausted) before the STOP byte.
    body = (_msg_header("ping", TMessageType.CALL)
            + struct.pack("!bh", TType.BYTE, 1) + b"\x01")
    with pytest.raises(TProtocolException):
        _, _, _, reader = decode_frame(body)
        read_body_struct(reader, idl.DeviceService.ping_args())


def test_trailing_bytes_after_struct():
    args = idl.DeviceService.ping_args()
    good = encode_message("ping", TMessageType.CALL, 1, args)
    payload = good[4:] + b"\x01\x02"  # extra junk after the STOP
    with pytest.raises(TProtocolException) as ei:
        _, _, _, reader = decode_frame(payload)
        read_body_struct(reader, idl.DeviceService.ping_args())
    assert "trailing" in str(ei.value)


def test_corruption_inside_unknown_field_is_detected():
    # Field id 99 is not part of read_args; its (broken) nested list must
    # still be validated while skipping.
    body = (_msg_header("read", TMessageType.CALL)
            + struct.pack("!bh", TType.LIST, 99)
            + struct.pack("!bi", TType.I32, -7)  # negative list size
            + b"\x00")
    with pytest.raises(TProtocolException) as ei:
        _, _, _, reader = decode_frame(body)
        read_body_struct(reader, idl.DeviceService.read_args())
    assert ei.value.type == TProtocolException.NEGATIVE_SIZE


def test_unknown_field_overrunning_frame_is_detected():
    body = (_msg_header("read", TMessageType.CALL)
            + struct.pack("!bh", TType.STRING, 99)
            + struct.pack("!i", 50)  # claims 50 bytes, frame has far fewer
            + b"abc"
            + b"\x00")
    with pytest.raises(TProtocolException):
        _, _, _, reader = decode_frame(body)
        read_body_struct(reader, idl.DeviceService.read_args())


def test_frame_reader_refuses_negative_and_oversized_read():
    r = FrameReader(b"abcd")
    with pytest.raises(TProtocolException):
        r.read(-1)
    with pytest.raises(TProtocolException):
        r.read(10)


def test_nested_map_negative_size():
    body = (_msg_header("read", TMessageType.CALL)
            + struct.pack("!bh", TType.MAP, 99)
            + struct.pack("!bbi", TType.STRING, TType.STRING, -3)
            + b"\x00")
    with pytest.raises(TProtocolException) as ei:
        _, _, _, reader = decode_frame(body)
        read_body_struct(reader, idl.DeviceService.read_args())
    assert ei.value.type == TProtocolException.NEGATIVE_SIZE
