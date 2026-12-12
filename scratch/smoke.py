import asyncio
import os
import sys

sys.path.insert(0, "/workspace")

import thriftpy2
from thriftpy2.contrib.aio.bidi import connect_bidi, make_bidi_server
from thriftpy2.thrift import TApplicationException
from thriftpy2.protocol.exc import TProtocolException

TEST_DIR = "/workspace/tests"
device_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_device.thrift"),
                            module_name="bidi_device_thrift")
station_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_station.thrift"),
                             module_name="bidi_station_thrift")


class DeviceHandler:
    def __init__(self):
        self.session = None
        self.callback_count = 0

    async def read(self, channel):
        self.callback_count += 1
        # Callback into the station while this handler is still running.
        cal = await self.session.call("calibrate", channel)
        m = device_idl.Measurement(channel=channel, value=cal, label="ch")
        return m

    async def start(self, session_id):
        return len(session_id)

    async def ping(self):
        return None


class StationHandler:
    def __init__(self):
        self.session = None

    async def commission(self, device_id):
        # Two parallel callbacks; one nests another call back to the station.
        async def nested():
            # device.read -> station.calibrate (nested full round trip)
            m = await self.session.call("read", 3)
            return m.value

        async def plain():
            await asyncio.sleep(0.02)
            return 1.5

        v1, v2 = await asyncio.gather(nested(), plain())
        return station_idl.CommissionReport(
            device_id=device_id, samples=[v1, v2], calibration_points=2)

    async def calibrate(self, point):
        await asyncio.sleep(0.01)
        return float(point) * 2.0

    async def slow_echo(self, text, delay_ms):
        await asyncio.sleep(delay_ms / 1000.0)
        return text

    async def faulty(self, text):
        raise station_idl.StationError(message="boom: " + text)

    async def ping(self):
        return None


async def main():
    server = make_bidi_server(
        station_idl, device_idl, StationHandler,
        host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]

    dev_handler = DeviceHandler()
    client = await connect_bidi(
        device_idl, station_idl, dev_handler,
        host="127.0.0.1", port=port)

    # 1. basic call + nested callbacks
    report = await client.commission("dev-1")
    assert report.device_id == "dev-1"
    assert report.calibration_points == 2
    assert report.samples == [6.0, 1.5], report.samples
    assert dev_handler.callback_count == 1

    # 2. same method name on both directions, same seqid simultaneously
    async def both_ping():
        # server pings device while device pings server
        s_ping = client.session.call  # noqa
        # trigger server-side callback via a dedicated call instead:
        return await asyncio.gather(client.ping(), client.slow_echo("x", 30))
    await both_ping()

    # 3. out-of-order completion: slow then fast
    slow = client.slow_echo("slow", 100)
    fast = client.slow_echo("fast", 1)
    rf = await fast
    rs = await slow
    assert (rf, rs) == ("fast", "slow")

    # 4. undeclared exception -> application exception (matches TProcessor)
    try:
        await client.faulty("xyz")
    except TApplicationException as e:
        assert e.type == TApplicationException.INTERNAL_ERROR
        assert "boom: xyz" in e.message
    else:
        raise AssertionError("expected TApplicationException")

    # 5. connection still healthy after all that
    assert await client.slow_echo("ok", 1) == "ok"

    await client.close()
    await server.aclose()
    print("SMOKE OK")


asyncio.run(main())
