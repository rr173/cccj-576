import asyncio
import os
import sys

sys.path.insert(0, "/workspace")

import thriftpy2
from thriftpy2.contrib.aio.bidi import (
    CancelledError, SessionClosedError, connect_bidi, make_bidi_server)
from thriftpy2.contrib.aio.bidi.calls import current_call

TEST_DIR = "/workspace/tests"
device_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_device.thrift"),
                            module_name="bidi_device_c_thrift")
station_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_station.thrift"),
                             module_name="bidi_station_c_thrift")


class DeviceHandler:
    def __init__(self, events):
        self.session = None
        self.events = events
        self.cleanup_finished = asyncio.Event()

    async def read(self, channel):
        cal = await self.session.call("calibrate", channel)
        return device_idl.Measurement(channel=channel, value=cal, label="c")

    async def start(self, session_id):
        return len(session_id)

    async def ping(self):
        return None

    async def slow_callback(self, tag):
        self.events["slow_started"].set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            # Simulate some synchronous-ish async cleanup.
            await asyncio.sleep(0.05)
            raise
        return 0.0

    async def cleanup_callback(self, tag):
        # Nested call back into the station while this handler runs.
        cal_task = asyncio.create_task(self.session.call("calibrate", 99))
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await self.events["allow_cleanup"].wait()
            self.cleanup_finished.set()
            raise
        return await cal_task


class StationHandler:
    def __init__(self, events):
        self.session = None
        self.events = events

    async def long_commission(self, device_id):
        async def plain_branch():
            await self.session.call("slow_callback", 1)

        async def nested_branch():
            # device.cleanup_callback itself nests a call back into the
            # station (calibrate), and that calibration blocks until the
            # test releases it.
            await self.session.call("cleanup_callback", 2)

        await asyncio.gather(plain_branch(), nested_branch())
        return "done"

    async def calibrate(self, point):
        self.events["cal_started"].set()
        await self.events["allow_cal"].wait()
        return float(point)

    async def commission(self, device_id):
        return station_idl.CommissionReport(
            device_id=device_id, samples=[1.0], calibration_points=1)

    async def slow_echo(self, text, delay_ms):
        await asyncio.sleep(delay_ms / 1000.0)
        return text

    async def faulty(self, text):
        raise RuntimeError("boom: " + text)

    async def declared_failure(self, text):
        raise station_idl.StationError(message="nope: " + text)

    async def ping(self):
        return None


async def _watchdog():
    for _ in range(20):
        await asyncio.sleep(0.5)
    print("=== WATCHDOG PENDING TASKS ===", flush=True)
    for t in asyncio.all_tasks():
        if t.done():
            continue
        c = t.get_coro()
        f = c.cr_frame
        print("PEND", getattr(c, "cr_code", c).co_name,
              f.f_code.co_filename.split("/")[-1], f.f_lineno,
              list(f.f_locals.keys())[:6], flush=True)


async def main():
    wd = asyncio.create_task(_watchdog())
    events = {
        "slow_started": asyncio.Event(),
        "cal_started": asyncio.Event(),
        "allow_cal": asyncio.Event(),
        "allow_cleanup": asyncio.Event(),
    }

    server = make_bidi_server(
        station_idl, device_idl, lambda: StationHandler(events),
        host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]

    dev = DeviceHandler(events)
    client = await connect_bidi(
        device_idl, station_idl, dev, host="127.0.0.1", port=port)

    call_handle = await client.session.begin_call("long_commission", "d1")
    # Wait until both branches are in flight.
    await events["slow_started"].wait()
    await events["cal_started"].wait()
    await asyncio.sleep(0.05)  # let cleanup_callback settle into sleep

    cancel_task = asyncio.create_task(client.session.cancel(call_handle))
    # While cleanup is blocked, cancellation must NOT be confirmed.
    done, _ = await asyncio.wait({cancel_task}, timeout=0.3)
    assert not done, "cancel confirmed before cleanup finished"

    # Meanwhile, another independent call on the same connection works,
    # even though the revoked subtree is still draining.
    assert await client.slow_echo("parallel", 10) == "parallel"

    # Release the calibration, then the device cleanup.
    events["allow_cal"].set()
    await asyncio.sleep(0.05)
    done, _ = await asyncio.wait({cancel_task}, timeout=0.3)
    assert not done, "cancel confirmed while device cleanup still running"
    events["allow_cleanup"].set()

    await asyncio.wait_for(cancel_task, timeout=3.0)
    assert dev.cleanup_finished.is_set()

    # The originator's call future resolves with CancelledError, exactly once.
    try:
        await call_handle.future
    except CancelledError:
        pass
    else:
        raise AssertionError("expected CancelledError")
    assert call_handle.future.done()

    # A late reply cannot resurrect or redirect the outcome.
    # Connection remains usable for fresh calls.
    assert await client.slow_echo("after", 5) == "after"

    await client.close()
    await server.aclose()
    wd.cancel()
    print("CANCEL SMOKE OK")


asyncio.run(main())
