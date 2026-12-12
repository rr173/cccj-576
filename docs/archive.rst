============================
Frame Archive (thriftpy2.archive)
============================

.. module:: thriftpy2.archive

``thriftpy2.tape`` transcodes a tape into good frames whose bytes live in a
transcoder's temporary directory: close the session and the outputs vanish.
:mod:`thriftpy2.archive` gives those frames a durable home on local disk so a
reviewer can reopen the same bytes later, even after the original tape and
the transcoding session are gone.

Concepts
========

* **collection point / volume**: a tape is identified by the pair
  ``(point, volume)``.  Different collection points may reuse the same volume
  name, and frame sequence numbers are independent per volume.
* **batch**: one atomic submission.  A batch may add or fully replace several
  volumes; it becomes visible as a whole when :meth:`Archive.commit_many`
  returns.
* **review point**: a named, immutable snapshot of one fully committed state.
  Reads through a review point always return the same volumes, frame
  sequences and bytes until the reviewer revokes it.
* **compaction**: reclaims frame bytes that no current volume and no live
  review point references.

Frames are stored content-addressably: each distinct framed message is
written once under the sha256 of its bytes, and every volume or snapshot
only references hashes.  Repeated corrections, shared frames and long-lived
review points therefore cost no duplicate storage, and compaction needs no
staging copy.

Submitting a batch
==================

.. code:: python

    from thriftpy2.archive import open_archive, FrameVolume, FrameInput

    arc = open_archive("/var/lib/thrift-archive")

    # One batch replacing two volumes at once.
    arc.commit_many([
        FrameVolume("station-1", "tape-7", "compact",
                    {0: frame_bytes_0, 1: frame_bytes_1}),
        FrameVolume("station-2", "tape-7", "binary",
                    [FrameInput(0, other_bytes)]),
    ])

    # Single-volume convenience form.
    arc.commit("station-1", "tape-8", "compact", {0: frame_bytes})

The frame bytes are stored verbatim - pass the complete standard Thrift
framed message, outer 4-byte length header included; the same bytes come
back from every read.  The batch id returned is a monotonic integer.

Reading the current state
=========================

.. code:: python

    for vol in arc.list_volumes():
        print(vol.point, vol.volume, vol.protocol, vol.sequences)

    seqs = arc.list_frames("station-1", "tape-7")
    data = arc.read_frame("station-1", "tape-7", seqs[0])

Review points
=============

.. code:: python

    arc.register_review("2026-12-12-run")

    # ...later, after further corrections and even after compaction:
    review = arc.open_review("2026-12-12-run")
    for vol in review.list_volumes():
        for seq in vol.sequences:
            original = review.read_frame(vol.point, vol.volume, seq)

    arc.revoke_review("2026-12-12-run")   # name is free again afterwards

Registering a name that already exists raises
:class:`ReviewAlreadyExists`; opening or revoking an unknown name raises
:class:`ReviewNotFound`.

Compaction and concurrency
==========================

.. code:: python

    result = arc.compact()
    print(result.removed, result.bytes_freed)

Compaction takes the exclusive lock only for short bookkeeping phases.  In
between, while stored frames are being verified, the lock is released so
another process can commit a new batch and register a review point before
``compact`` returns.  Objects referenced by the current state or any live
review point are never unlinked, so snapshots stay readable throughout.
The archive never keeps an unlinked file open; reclaimed blocks return to
the filesystem immediately.  Use :func:`allocated_bytes` to measure the real
allocated footprint (``st_blocks * 512``, including block rounding).

Crash semantics
===============

All metadata is published with one ``fsync`` + atomic ``rename``, and frame
objects are fully written and fsynced before they are named.  A process
killed (``SIGKILL``, power loss) during a commit therefore leaves, after
reopen, either the whole batch applied or none of it - never a partial
volume.  Already confirmed batches and review-point changes stay in effect,
live review points keep returning every original frame, and the reopened
archive accepts new commits and compactions.  Staging files left by the
interrupted writer are removed by the next compaction.
