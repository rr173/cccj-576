#!/usr/bin/env python3
"""Subprocess helper for the archive test-suite.  Always run with -I.

Modes::

    commit   ROOT POINT VOLUME PROTOCOL MESSAGE...
    read     ROOT POINT VOLUME SEQ            -> frame bytes on stdout
    review   ROOT NAME                          (register / open / revoke)
    compact  ROOT [HANDOFF_SECONDS]            (prints CompactResult)
    slow-commit ROOT POINT VOLUME PROTOCOL SIZE_MIB [STATE_FILE]

``slow-commit`` writes one large frame in small chunks while announcing its
progress on stdout, so a parent can SIGKILL it mid-write.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import load_archive_module  # noqa: E402

archive = load_archive_module()


def main(argv):
    mode = argv[1]
    root = argv[2]
    arc = archive.open_archive(root)
    try:
        if mode == "commit":
            point, volume, protocol = argv[3], argv[4], argv[5]
            frames = {i: msg.encode() for i, msg in enumerate(argv[6:])}
            bid = arc.commit(point, volume, protocol, frames)
            print("committed", bid)
        elif mode == "read":
            point, volume, seq = argv[3], argv[4], int(argv[5])
            sys.stdout.buffer.write(arc.read_frame(point, volume, seq))
        elif mode == "review":
            action, name = argv[3], argv[4]
            if action == "register":
                arc.register_review(name)
                print("registered", name)
            elif action == "revoke":
                arc.revoke_review(name)
                print("revoked", name)
            elif action == "list":
                print(" ".join(r.name for r in arc.list_reviews()))
            else:
                raise SystemExit("unknown review action %r" % action)
        elif mode == "compact":
            handoff = float(argv[3]) if len(argv) > 3 else 0.25
            result = arc.compact(
                handoff=handoff,
                on_phase=lambda phase: print("phase", phase, flush=True))
            print("compact", result)
        elif mode == "slow-commit":
            point, volume, protocol = argv[3], argv[4], argv[5]
            size_mib = int(argv[6])
            # Distinct, incompressible content per invocation.
            total = size_mib * 1024 * 1024
            blob = bytearray(total)
            seed = os.urandom(32)
            counter = 0
            while counter < total:
                chunk = os.urandom(min(1 << 20, total - counter))
                blob[counter:counter + len(chunk)] = chunk
                counter += len(chunk)
            blob[0:32] = seed
            print("ready", flush=True)
            arc.commit(point, volume, protocol, {0: bytes(blob)})
            print("done", flush=True)
        else:
            raise SystemExit("unknown mode %r" % mode)
    finally:
        arc.close()


if __name__ == "__main__":
    main(sys.argv)
