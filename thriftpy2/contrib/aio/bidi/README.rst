# Bidirectional async RPC sessions

`thriftpy2.contrib.aio.bidi` adds full-duplex, multiplexed Thrift RPC over a
single TCP connection, on top of the standard **Framed Binary** transport.

## What it solves

The stock `make_aio_server` processes one request at a time per connection and
its `make_aio_client` cannot service callbacks while waiting for a reply. On a
single connection that means:

* a second `CALL` cannot be handled while the first handler is still running;
* neither side can call the other *back* while a call is in flight.

This package runs one reader task per connection that demultiplexes frames, so
both endpoints can issue and serve calls concurrently on the same socket.

## Wire model

* One frame per message; each frame is a strict-Binary message with the
  version header. `CALL`, `REPLY` and `EXCEPTION` are supported.
* Sequence ids are namespaced **per direction**. Both peers may use seqid 1 at
  the same time; replies are routed by the receiver's own outbound table.
* Replies may complete in any order.
* Revocation uses ordinary framed Binary control messages on a reserved
  oneway method (`__thriftpy2_session_control__`), carrying `CANCEL` and
  `CANCEL_ACK`. Control frames use their own seqid space and never collide with
  IDL methods.

## Usage

Each process loads its own local service and the peer's service:

```python
from thriftpy2.contrib.aio.bidi import connect_bidi, make_bidi_server

# server side
server = make_bidi_server(station_idl, device_idl, StationHandler,
                          host="127.0.0.1", port=0)
await server.start()

# client side (the same connection also serves inbound callbacks)
client = await connect_bidi(device_idl, station_idl, DeviceHandler(),
                            host="127.0.0.1", port=port)
await client.commission("unit-42")
```

Handlers receive the session via a `set_session(session)` hook or a plain
`session` attribute, and call the peer through it:

```python
class DeviceHandler:
    async def read(self, channel):
        value = await self.session.call("calibrate", channel)  # callback
        return Measurement(channel=channel, value=value)
```

### Cancellation

```python
handle = await session.begin_call("commission", "unit-42")
await session.cancel(handle)   # blocks until the whole subtree has drained
```

A call and **every call it spawned, recursively** (in both directions) form a
cancellation tree. `cancel()`:

1. sends `CANCEL` frames down the tree;
2. interrupts local handler tasks, whose `finally` blocks run asynchronous
   cleanup;
3. waits for every remote subtree to drain and return a `CANCEL_ACK`;
4. only then confirms. A broken connection raises `SessionClosedError` instead
   of pretending the revocation was confirmed.

A call settles exactly once. A late normal reply after revocation is dropped
and never delivered to another caller.

## Error handling

* A malformed frame whose outer length and message header are intact is
  reported and skipped; the next frame on the connection still works.
* Bad request bodies never reach a handler; the originator receives a
  `TApplicationException(PROTOCOL_ERROR)`.
* A bad reply only fails its single waiting caller (`TProtocolException`);
  every other call and the session itself keep working.
* Negative container lengths, fields overrunning the frame end, missing `STOP`
  bytes and trailing bytes after the struct are all detected — including
  corruption hidden in IDL-undefined (skipped) fields.
* A non-positive outer frame length or a disconnect in the middle of a frame
  cannot be resynchronized, so the session ends, all in-flight callers are
  notified with `SessionClosedError`, and the listening server keeps accepting
  new connections.

See `examples/bidi_rpc/` for a runnable two-process demonstration.
