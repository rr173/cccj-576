"""Session control messages.

The session needs a small amount of control traffic on top of ordinary
Thrift RPC: revoking a call and acknowledging a revocation.  It is carried
as perfectly ordinary framed Binary Thrift messages, using a reserved
service with a reserved method name so it can never collide with an IDL
method:

* ``__thriftpy2_session_control__`` ``oneway void`` messages are the
  control frames.  They are oneway (no per-frame reply); revocation
  acknowledgement is itself an explicit control frame, which lets an ack
  wait until an entire cancellation subtree has drained.

Control frames use their own, independent sequence id space.
"""

import thriftpy2

_CONTROL_THRIFT = """
namespace py thriftpy2.contrib.aio.bidi.control

enum ControlKind {
    CANCEL = 1,
    CANCEL_ACK = 2,
}

struct ControlMessage {
    1: required ControlKind kind,
    // Direction-relative seqid of the call being cancelled. On a CANCEL
    // frame this identifies an inbound call at the receiver; the receiver
    // echoes it back unchanged in the matching CANCEL_ACK.
    2: required i64 target_seqid,
    3: optional string reason,
}

service SessionControlService {
    oneway void __thriftpy2_session_control__(1: ControlMessage msg);
}
"""

CONTROL_METHOD = "__thriftpy2_session_control__"
CONTROL_CANCEL = 1
CONTROL_CANCEL_ACK = 2

_control_mod = None


def get_control_module():
    global _control_mod
    if _control_mod is None:
        import io
        _control_mod = thriftpy2.load_fp(
            io.StringIO(_CONTROL_THRIFT),
            "thriftpy2_contrib_aio_bidi_control_thrift")
    return _control_mod
