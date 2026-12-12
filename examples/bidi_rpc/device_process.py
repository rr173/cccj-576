"""Device process for the bidirectional RPC example.

The device opens exactly one TCP connection to the station. Over that single
connection it both calls station services and serves the station's
callbacks. The script starts a commission, then revokes it and waits for the
cancellation to be confirmed only after every handler (including the nested
calibration) has finished its asynchronous cleanup.
"""
import asyncio
import os
import sys

import thriftpy2

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__),
                                                "..", "..")))

from thriftpy2.contrib.aio.bidi import CancelledError, connect_bidi  # noqa: E402

HERE = os.path.dirname(__file__)
device_idl = thriftpy2.load(os.path.join(HERE, "device.thrift"),
                            module_name="example_device_thrift")
station_idl = thriftpy2.load(os.path.join(HERE, "station.thrift"),
                             module_name="example_station_thrift")


class DeviceHandler:
    def __init__(self):
        self.session = None  # injected on connect

    # -- DeviceService (inbound callbacks from the station) ---------------

    async def read(self, channel):
        value = await self.session.call("calibrate", channel)
        return device_idl.Measurement(channel=channel, value=value,
                                      label="ch%d" % channel)

    async def slow_callback(self, tag):
        print("[device] slow_callback(%d) running" % tag)
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            print("[device] slow_callback(%d) cancelled; cleaning up" % tag)
            await asyncio.sleep(0.05)
            raise
        return float(tag)

    async def cleanup_callback(self, tag):
        nested = asyncio.create_task(self.session.call("calibrate", 7))
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            print("[device] cleanup_callback(%d) cancelled; waiting for "
                  "nested calibration to drain" % tag)
            await asyncio.sleep(0.1)  # simulate asynchronous cleanup
            raise
        return await nested

    async def ping(self):
        return None


async def main():
    port = int(sys.argv[1])
    client = await connect_bidi(
        device_idl, station_idl, DeviceHandler(),
        host="127.0.0.1", port=port)

    # A normal full-duplex round trip.
    print("[device] echo ->", await client.echo("hello station"))

    # Start a commission that fans out into callbacks on this device.
    commission = await client.session.begin_call("commission", "unit-42")
    await asyncio.sleep(0.2)  # let the station's callbacks get going

    # Revoke it. cancel() returns only after the whole distributed subtree
    # has drained and cleanup on both sides has completed.
    print("[device] revoking commission ...")
    await client.session.cancel(commission)
    try:
        await commission.future
    except CancelledError:
        print("[device] cancellation confirmed; commission fully torn down")

    # The connection is still usable for the next shift.
    print("[device] post-cancel echo ->", await client.echo("next shift"))
    await client.close()


if __name__ == "__main__":
    asyncio.run(main())
