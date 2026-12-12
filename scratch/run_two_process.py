import asyncio
import os
import sys

ENV = dict(os.environ, THRIFTPY2_NO_CYTHON="1", PYTHONPATH="/workspace")
HERE = "/workspace/examples/bidi_rpc"


async def main():
    station = await asyncio.create_subprocess_exec(
        sys.executable, "-u", os.path.join(HERE, "station_process.py"), "0",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        env=ENV)

    # Read the advertised port from the station's first line.
    first = await station.stdout.readline()
    print("station:", first.decode().strip())
    port = int(first.decode().strip().split("=")[1])

    device = await asyncio.create_subprocess_exec(
        sys.executable, "-u", os.path.join(HERE, "device_process.py"),
        str(port),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        env=ENV)

    dev_out, _ = await asyncio.wait_for(device.communicate(), timeout=15)
    print(dev_out.decode())
    rc = device.returncode
    station.terminate()
    await station.wait()
    rest = await station.stdout.read()
    print("=== station ===")
    print(rest.decode())
    print("DEVICE_RC=%d" % rc)
    assert rc == 0


asyncio.run(main())
