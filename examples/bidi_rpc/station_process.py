"""Maintenance-station process for the bidirectional RPC example.

It loads its own local service definition (StationService) and the device's
service definition (DeviceService). When a device calls ``commission``, the
station fans out two parallel callbacks *to the device* over that same
connection; one callback itself issues a nested call back into the station.
"""
import asyncio
import os
import sys

import thriftpy2

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__),
                                                "..", "..")))

from thriftpy2.contrib.aio.bidi import make_bidi_server  # noqa: E402

HERE = os.path.dirname(__file__)
device_idl = thriftpy2.load(os.path.join(HERE, "device.thrift"),
                            module_name="example_device_thrift")
station_idl = thriftpy2.load(os.path.join(HERE, "station.thrift"),
                             module_name="example_station_thrift")


class StationHandler:
    def __init__(self):
        self.session = None  # injected by the server per connection

    # -- StationService (inbound from the device) ------------------------

    async def commission(self, device_id):
        print("[station] commission from %s; calling the device back"
              % device_id)

        async def plain_branch():
            await asyncio.sleep(0.05)
            return await self.session.call("slow_callback", 1)

        async def nested_branch():
            # device.cleanup_callback -> station.calibrate (nested round trip)
            return await self.session.call("cleanup_callback", 2)

        a, b = await asyncio.gather(plain_branch(), nested_branch())
        return station_idl.CommissionReport(
            device_id=device_id, samples=[a, b])

    async def calibrate(self, point):
        print("[station] nested calibrate(%d) from a device callback" % point)
        return float(point) * 10.0

    async def echo(self, text):
        return text

    async def ping(self):
        return None


async def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    server = make_bidi_server(
        station_idl, device_idl, StationHandler,
        host="127.0.0.1", port=port)
    await server.start()
    actual_port = server._server.sockets[0].getsockname()[1]
    print("STATION_PORT=%d" % actual_port, flush=True)
    try:
        await asyncio.Event().wait()  # serve forever
    except asyncio.CancelledError:
        pass
    finally:
        await server.aclose()


if __name__ == "__main__":
    asyncio.run(main())
