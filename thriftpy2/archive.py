"""Persistent archive for transcoded, framed Thrift recordings.

The transcoder in :mod:`thriftpy2.tape` writes each good frame to a temporary
file that disappears when the transcoding session closes.  This module keeps
those frames on local disk instead:

* A *submitter* archives one batch of good frames, grouped by collection
  point and tape (volume) name.  A batch may add or fully replace several
  volumes at once and becomes visible as a whole when the commit returns.
* A *reviewer* reads the current volumes or registers a named *review
  point*: an immutable snapshot of one fully committed state.  Reads through
  a review point always return the same volumes, frames and bytes, until the
  reviewer revokes the point.
* A *maintainer* runs :meth:`Archive.compact` to reclaim frame objects that
  no current volume and no surviving review point references.

Storage model
-------------

Frames are opaque bytes to this module (a complete standard Thrift framed
message, including the 4-byte outer length header).  Each distinct frame is
stored once in ``objects/`` under the sha256 of its bytes (content
addressable storage).  Volumes and review points only reference hashes, so
repeated corrections to one volume, shared frames and long-lived snapshots
cost no duplicate storage, and compaction never needs a staging copy of
live data.

All metadata changes are published with one ``rename(2)`` over an
``fsync``-ed temporary file.  A process killed at any instant therefore
leaves either the old metadata or the new metadata, never a mixture: a
batch whose result never returned is either entirely applied or entirely
absent after reopening.  Cross-process mutual exclusion uses ``flock(2)``
on ``LOCK``; an in-process lock additionally serialises threads sharing an
:class:`Archive` instance.

Compaction runs in three phases so commits are never blocked while history
is being examined:

1. exclusive lock: enumerate every object and compute the live set from the
   current state and all surviving review points;
2. **lock released**: verify live objects on disk; a concurrent process can
   commit a new batch and register a review point in this window;
3. exclusive lock again: recompute the live set from fresh metadata and
   unlink only objects that are still unreferenced.

Objects referenced by any committed state or review point are never
unlinked, so review points stay readable throughout compaction and survive
it.  The archive never keeps a deleted file open, so unlinked bytes are
returned to the filesystem immediately.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import io
import json
import os
import struct
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import (
    Any, BinaryIO, Callable, Dict, Iterable, Iterator, List, Optional, Tuple,
    Union,
)

__all__ = [
    "Archive",
    "FrameInput",
    "FrameVolume",
    "VolumeInfo",
    "ReviewInfo",
    "CompactResult",
    "ArchiveError",
    "VolumeNotFound",
    "FrameNotFound",
    "ReviewNotFound",
    "ReviewAlreadyExists",
    "allocated_bytes",
    # incremental handoff
    "HandoffInfo",
    "HandoffImportInfo",
    "HandoffError",
    "HandoffTruncated",
    "HandoffCorrupt",
    "HandoffInvalidRange",
    "HandoffFormatError",
    "HandoffBaseMismatch",
    "export_handoff",
    "import_handoff",
]

STATE_NAME = "state.json"
LOCK_NAME = "LOCK"
OBJECTS_DIR = "objects"
REVIEWS_DIR = "reviews"
TMP_DIR = "tmp"
_METADATA_VERSION = 1
_READ_CHUNK = 1024 * 1024

_PROTOCOL_ALIASES = {
    "binary": "binary",
    "bin": "binary",
    "compact": "compact",
}


def _normalize_protocol(value: Any) -> str:
    """Validate and normalise the target protocol label of a volume."""
    if isinstance(value, str):
        try:
            return _PROTOCOL_ALIASES[value.strip().lower()]
        except KeyError:
            pass
    name = getattr(value, "__name__", str(value)).lower()
    if "compact" in name:
        return "compact"
    if "binary" in name or "cybin" in name:
        return "binary"
    raise ValueError(
        "unsupported protocol %r; expected 'binary' or 'compact'" % (value,))


# ---------------------------------------------------------------------------
# errors
# ---------------------------------------------------------------------------

class ArchiveError(Exception):
    """Base class for archive failures."""


class VolumeNotFound(ArchiveError, KeyError):
    """No archived volume matches the given collection point and name."""

    def __init__(self, point: str, volume: str) -> None:
        super().__init__("volume %r is not archived at collection point %r"
                         % (volume, point))
        self.point = point
        self.volume = volume


class FrameNotFound(ArchiveError, KeyError):
    """The volume has no frame with the requested in-tape sequence."""

    def __init__(self, point: str, volume: str, seq: int) -> None:
        super().__init__("frame %d not found in volume %r of %r"
                         % (seq, volume, point))
        self.point = point
        self.volume = volume
        self.seq = seq


class ReviewNotFound(ArchiveError, KeyError):
    """No (longer living) review point carries that name."""

    def __init__(self, name: str) -> None:
        super().__init__("review point %r does not exist" % name)
        self.name = name


class ReviewAlreadyExists(ArchiveError):
    """A live review point already uses the requested name."""

    def __init__(self, name: str) -> None:
        super().__init__("review point %r already exists" % name)
        self.name = name


# ---------------------------------------------------------------------------
# handoff errors
# ---------------------------------------------------------------------------

class HandoffError(ArchiveError):
    """Base class for incremental handoff package failures.

    All package failures are raised before a review point is published, so a
    rejected package never changes the receiving archive and the caller may
    try again with a complete package on a fresh stream.
    """


class HandoffTruncated(HandoffError):
    """The byte stream ended before the package was complete."""

    def __init__(self, needed: int, got: int) -> None:
        super().__init__(
            "handoff package is truncated: needed %d more byte(s), got %d"
            % (needed, got))
        self.needed = needed
        self.got = got


class HandoffCorrupt(HandoffError):
    """A checksum or the package trailer does not match its declared value."""

    def __init__(self, detail: str) -> None:
        super().__init__("handoff package is corrupt: " + detail)
        self.detail = detail


class HandoffInvalidRange(HandoffError):
    """A package record declares a length, count or offset out of range."""

    def __init__(self, detail: str) -> None:
        super().__init__("handoff package declares an invalid range: " + detail)
        self.detail = detail


class HandoffFormatError(HandoffError):
    """The package is not a thriftpy2 handoff package this code can read."""

    def __init__(self, detail: str) -> None:
        super().__init__("handoff package has an unsupported format: " + detail)
        self.detail = detail


class HandoffBaseMismatch(HandoffError):
    """The local base point's volumes, frames or bytes differ from the pack's.

    The package records a manifest of the base point it was built against.
    Matching is by the complete volume directory and every frame's content
    digest, never by review-point name, local batch id or frame length.
    """

    def __init__(self, detail: str) -> None:
        super().__init__(
            "local base point does not match the handoff package: " + detail)
        self.detail = detail



# ---------------------------------------------------------------------------
# public value objects
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class FrameInput:
    """One good frame offered for archiving.

    ``seq`` is the frame's original sequence number inside its source tape;
    ``data`` is the complete standard Thrift framed message (outer 4-byte
    length header included), stored verbatim and returned byte for byte.
    """

    seq: int
    data: bytes

    def __post_init__(self) -> None:
        if isinstance(self.seq, bool) or not isinstance(self.seq, int):
            raise ValueError("frame sequence must be an int, not %r"
                             % type(self.seq).__name__)
        if self.seq < 0:
            raise ValueError("frame sequence must be non-negative, got %d"
                             % self.seq)
        if not isinstance(self.data, (bytes, bytearray, memoryview)):
            raise ValueError("frame data must be bytes-like, not %r"
                             % type(self.data).__name__)
        if len(self.data) == 0:
            raise ValueError("frame %d has no bytes" % self.seq)


@dataclass(frozen=True)
class FrameVolume:
    """One volume in an :meth:`Archive.commit_many` batch.

    ``frames`` is either a mapping of in-tape sequence numbers to complete
    framed Thrift bytes, or an iterable of :class:`FrameInput` objects.
    Archiving a volume fully replaces whatever was archived under the same
    collection point / volume name.
    """

    point: str
    volume: str
    protocol: str
    frames: "Any"


@dataclass(frozen=True)
class VolumeInfo:
    """Description of one archived volume inside some state or snapshot."""

    point: str
    volume: str
    protocol: str
    sequences: List[int] = field(default_factory=list)

    @property
    def key(self) -> str:
        return self.point + "/" + self.volume


@dataclass(frozen=True)
class ReviewInfo:
    """Description of a registered review point."""

    name: str
    batch: int
    volumes: List[VolumeInfo]


@dataclass(frozen=True)
class CompactResult:
    """Outcome of one :meth:`Archive.compact` run."""

    objects_before: int
    objects_after: int
    removed: int
    bytes_freed: int
    live_objects: int


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------

def _validate_name(value: Any, what: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("%s must be a non-empty string" % what)
    if value in (".", "..") or "/" in value or "\x00" in value:
        raise ValueError("invalid %s %r" % (what, value))
    return value


def _volume_key(point: str, volume: str) -> str:
    return _validate_name(point, "collection point") + "/" + \
        _validate_name(volume, "volume name")


def _split_key(key: str) -> Tuple[str, str]:
    point, volume = key.split("/", 1)
    return point, volume


def _flock(fd: int, operation: int) -> None:
    """flock() that retries on EINTR."""
    while True:
        try:
            fcntl.flock(fd, operation)
            return
        except OSError as exc:
            if exc.errno != errno.EINTR:
                raise


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _hash_bytes(data: bytes) -> str:
    digest = hashlib.sha256()
    digest.update(data)
    return digest.hexdigest()


def _hash_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(_READ_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def allocated_bytes(root: str) -> int:
    """Disk blocks actually allocated under ``root``, in bytes.

    Counts every regular file's ``st_blocks * 512`` (the space the filesystem
    really allocated, i.e. including block rounding) plus each directory's
    blocks.  Open-but-deleted files are impossible by construction: the
    archive never unlinks a frame it is still reading, so nothing hidden
    needs to be accounted for separately.
    """
    total = 0
    for dirpath, dirnames, filenames in os.walk(root):
        total += os.stat(dirpath).st_blocks * 512
        for name in filenames:
            total += os.lstat(os.path.join(dirpath, name)).st_blocks * 512
    return total


# ---------------------------------------------------------------------------
# archive
# ---------------------------------------------------------------------------

class Archive:
    """A directory-backed frame archive, safe to open from several processes.

    Use :func:`open_archive` rather than constructing this class directly.
    """

    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        self._objects = os.path.join(self.root, OBJECTS_DIR)
        self._reviews = os.path.join(self.root, REVIEWS_DIR)
        self._tmp = os.path.join(self.root, TMP_DIR)
        self._state_path = os.path.join(self.root, STATE_NAME)
        self._lock_path = os.path.join(self.root, LOCK_NAME)
        self._tlock = threading.RLock()
        self._closed = False
        self._tmp_counter = 0

        os.makedirs(self._objects, exist_ok=True)
        os.makedirs(self._reviews, exist_ok=True)
        os.makedirs(self._tmp, exist_ok=True)
        # The lock file itself must persist for the lifetime of the archive.
        self._lockfd = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        self._ensure_state()

    # -- lifecycle -----------------------------------------------------------

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        os.close(self._lockfd)

    def __enter__(self) -> "Archive":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise ArchiveError("archive %r is closed" % self.root)

    @contextlib.contextmanager
    def _locked(self, shared: bool = False) -> Iterator[None]:
        """Serialise in-process threads and inter-process archive users."""
        self._check_open()
        with self._tlock:
            _flock(self._lockfd,
                   fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
            try:
                yield
            finally:
                _flock(self._lockfd, fcntl.LOCK_UN)

    # -- crash-safe file primitives ------------------------------------------

    def _tmp_path(self, suffix: str = ".tmp") -> str:
        self._tmp_counter += 1
        return os.path.join(
            self._tmp, "%d-%d-%08x%s" % (
                os.getpid(), self._tmp_counter,
                int.from_bytes(os.urandom(4), "big"), suffix))

    def _atomic_write_json(self, directory: str, path: str, obj: Any) -> None:
        tmp = self._tmp_path(suffix=".json")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(obj, f, sort_keys=True, separators=(",", ":"))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            _fsync_dir(directory)
        finally:
            with contextlib.suppress(FileNotFoundError):
                if os.path.exists(tmp):
                    os.unlink(tmp)

    def _object_path(self, digest: str) -> str:
        return os.path.join(self._objects, digest[:2], digest[2:])

    def _write_object(self, data: bytes) -> Tuple[str, int]:
        """Persist one frame as an immutable CAS object; return (hash, size).

        A fully named object is always a complete one: the bytes land in a
        private tmp file, are fsynced, and only then atomically renamed into
        place.  Concurrent writes of identical content converge on the same
        file, which is safe because content hashes are identity here.
        """
        digest = _hash_bytes(data)
        final = self._object_path(digest)
        size = len(data)
        try:
            if os.path.getsize(final) == size:
                return digest, size
        except FileNotFoundError:
            pass
        os.makedirs(os.path.dirname(final), exist_ok=True)
        tmp = self._tmp_path(suffix=".obj")
        try:
            with open(tmp, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, final)
            _fsync_dir(os.path.dirname(final))
        finally:
            with contextlib.suppress(FileNotFoundError):
                if os.path.exists(tmp):
                    os.unlink(tmp)
        return digest, size

    def _read_object(self, digest: str, expected_size: int) -> bytes:
        path = self._object_path(digest)
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError:
            raise ArchiveError(
                "frame object %s is missing from the archive" % digest) \
                from None
        if len(data) != expected_size or _hash_bytes(data) != digest:
            raise ArchiveError(
                "frame object %s is corrupt on disk" % digest)
        return data

    # -- metadata ------------------------------------------------------------

    def _empty_state(self) -> Dict[str, Any]:
        return {"version": _METADATA_VERSION, "next_batch": 1, "volumes": {}}

    def _ensure_state(self) -> None:
        # Called from __init__ before any other archive user can see us; the
        # lock file is already open, take the inter-process lock so two
        # processes creating the archive concurrently cannot interleave.
        with self._locked():
            if not os.path.exists(self._state_path):
                self._atomic_write_json(
                    self.root, self._state_path, self._empty_state())

    def _load_state(self) -> Dict[str, Any]:
        with open(self._state_path, "r", encoding="utf-8") as f:
            state = json.load(f)
        if not isinstance(state, dict) or "volumes" not in state:
            raise ArchiveError("archive metadata %r is unreadable"
                               % self._state_path)
        return state

    def _publish_state(self, state: Dict[str, Any]) -> None:
        self._atomic_write_json(self.root, self._state_path, state)

    def _review_path(self, name: str) -> str:
        return os.path.join(self._reviews, name + ".json")

    def _load_review(self, name: str) -> Dict[str, Any]:
        path = self._review_path(name)
        try:
            with open(path, "r", encoding="utf-8") as f:
                review = json.load(f)
        except FileNotFoundError:
            raise ReviewNotFound(name) from None
        if not isinstance(review, dict) or "volumes" not in review:
            raise ArchiveError("review point %r is unreadable" % name)
        return review

    def _list_review_files(self) -> List[str]:
        try:
            names = [n for n in os.listdir(self._reviews)
                     if n.endswith(".json")]
        except FileNotFoundError:
            return []
        return sorted(os.path.join(self._reviews, n) for n in names)

    # -- metadata (de)serialisation ------------------------------------------

    @staticmethod
    def _volume_from_entry(key: str,
                           entry: Dict[str, Any]) -> VolumeInfo:
        point, volume = _split_key(key)
        return VolumeInfo(
            point=point, volume=volume, protocol=entry["protocol"],
            sequences=sorted(int(seq) for seq in entry["frames"]))

    def _volumes_from_map(
            self, volumes: Dict[str, Dict[str, Any]]) -> List[VolumeInfo]:
        return [self._volume_from_entry(key, volumes[key])
                for key in sorted(volumes)]

    # -- commit --------------------------------------------------------------

    def commit(self, point: str, volume: str, protocol: str,
               frames: Dict[int, bytes]) -> int:
        """Archive one batch: add or fully replace a single volume.

        ``frames`` maps each original in-tape sequence number to the complete
        framed Thrift bytes.  The whole replacement becomes visible at once;
        the returned integer is the committed batch id.
        """
        return self.commit_many(
            [FrameVolume(point, volume, protocol, frames)])

    def commit_many(self, batches: Iterable["FrameVolume"]) -> int:
        """Atomically add or fully replace several volumes in one batch.

        Every volume is validated before any byte is written.  The batch is
        published with a single metadata rename, so a crash leaves either the
        whole batch applied or none of it.  Returns the committed batch id.
        """
        # Validate everything up front, before taking the lock.
        prepared: List[Tuple[str, str, List[FrameInput]]] = []
        seen_keys = set()
        for batch in batches:
            if not isinstance(batch, FrameVolume):
                raise ValueError(
                    "batches must contain FrameVolume objects, got %r"
                    % type(batch).__name__)
            key = _volume_key(batch.point, batch.volume)
            if key in seen_keys:
                raise ValueError("duplicate volume in batch: %r" % key)
            seen_keys.add(key)
            if not batch.frames:
                raise ValueError(
                    "volume %r has no good frames" % key)
            frame_inputs: List[FrameInput] = []
            frame_seqs = set()
            if isinstance(batch.frames, dict):
                items: Iterable[Any] = (
                    FrameInput(seq=seq, data=data)
                    for seq, data in batch.frames.items())
            else:
                items = batch.frames
            for item in items:
                if isinstance(item, FrameInput):
                    frame = item
                else:
                    frame = FrameInput(seq=item[0], data=item[1])
                if frame.seq in frame_seqs:
                    raise ValueError(
                        "duplicate frame sequence %d in volume %r"
                        % (frame.seq, key))
                frame_seqs.add(frame.seq)
                frame_inputs.append(frame)
            proto = _normalize_protocol(batch.protocol)
            prepared.append((key, proto, frame_inputs))
        if not prepared:
            raise ValueError("commit requires at least one volume")

        with self._locked():
            state = self._load_state()
            new_volumes: Dict[str, Dict[str, Any]] = {}
            for key, proto, frame_inputs in prepared:
                frames_map: Dict[str, Dict[str, int]] = {}
                for frame in frame_inputs:
                    digest, size = self._write_object(bytes(frame.data))
                    frames_map[str(frame.seq)] = {
                        "hash": digest, "size": size}
                new_volumes[key] = {
                    "protocol": proto,
                    "frames": frames_map,
                    "batch": state["next_batch"],
                }
            state["volumes"].update(new_volumes)
            batch_id = state["next_batch"]
            state["next_batch"] = batch_id + 1
            self._publish_state(state)
        return batch_id

    # -- current-state reads -------------------------------------------------

    def list_volumes(self) -> List[VolumeInfo]:
        """Describe every volume in the current committed state."""
        with self._locked(shared=True):
            state = self._load_state()
            return self._volumes_from_map(state["volumes"])

    def list_frames(self, point: str, volume: str) -> List[int]:
        """Return the sorted in-tape sequence numbers of one volume."""
        key = _volume_key(point, volume)
        with self._locked(shared=True):
            state = self._load_state()
            entry = state["volumes"].get(key)
            if entry is None:
                raise VolumeNotFound(point, volume)
            return sorted(int(seq) for seq in entry["frames"])

    def volume_protocol(self, point: str, volume: str) -> str:
        """Return the target protocol recorded for a current volume."""
        key = _volume_key(point, volume)
        with self._locked(shared=True):
            state = self._load_state()
            entry = state["volumes"].get(key)
            if entry is None:
                raise VolumeNotFound(point, volume)
            return entry["protocol"]

    def read_frame(self, point: str, volume: str, seq: int) -> bytes:
        """Read one current volume's frame back as its original bytes."""
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise ValueError("invalid frame sequence %r" % (seq,))
        key = _volume_key(point, volume)
        with self._locked(shared=True):
            state = self._load_state()
            entry = state["volumes"].get(key)
            if entry is None:
                raise VolumeNotFound(point, volume)
            ref = entry["frames"].get(str(seq))
            if ref is None:
                raise FrameNotFound(point, volume, seq)
            return self._read_object(ref["hash"], ref["size"])

    # -- review points -------------------------------------------------------

    def register_review(self, name: str) -> ReviewInfo:
        """Snapshot the current committed state under ``name``.

        The snapshot is immutable: later commits and compactions never change
        which volumes, frames and bytes it returns.  Names may be reused only
        after the previous point with that name has been revoked.
        """
        _validate_name(name, "review point name")
        path = self._review_path(name)
        with self._locked():
            if os.path.exists(path):
                raise ReviewAlreadyExists(name)
            state = self._load_state()
            review = {
                "version": _METADATA_VERSION,
                "name": name,
                "batch": state["next_batch"] - 1,
                # Deep copy of the volume map: the snapshot must not alias
                # the mutable current-state dictionaries.
                "volumes": json.loads(json.dumps(state["volumes"])),
            }
            self._atomic_write_json(self._reviews, path, review)
        return self._review_from_document(review)

    def revoke_review(self, name: str) -> None:
        """Permanently remove a review point.

        Afterwards queries under that name raise :class:`ReviewNotFound`;
        the name becomes available for registration again.
        """
        _validate_name(name, "review point name")
        path = self._review_path(name)
        with self._locked():
            try:
                os.unlink(path)
            except FileNotFoundError:
                raise ReviewNotFound(name) from None
            _fsync_dir(self._reviews)

    def list_reviews(self) -> List[ReviewInfo]:
        """Describe every currently live review point, ordered by name."""
        with self._locked(shared=True):
            result = []
            for path in self._list_review_files():
                with open(path, "r", encoding="utf-8") as f:
                    doc = json.load(f)
                result.append(self._review_from_document(doc))
            return result

    def open_review(self, name: str) -> "ReviewPoint":
        """Open a registered review point for snapshot reads.

        Raises :class:`ReviewNotFound` if no live point carries the name
        (including one revoked after this call: every read re-checks).
        """
        _validate_name(name, "review point name")
        with self._locked(shared=True):
            self._load_review(name)
        return ReviewPoint(self, name)

    def _review_from_document(self, doc: Dict[str, Any]) -> ReviewInfo:
        return ReviewInfo(
            name=doc["name"], batch=doc["batch"],
            volumes=self._volumes_from_map(doc["volumes"]))

    # -- incremental handoff -------------------------------------------------

    def export_handoff(self, base: Any, target: Any,
                       output: Any = None) -> Union[bytes, "HandoffInfo"]:
        """Build a correction package from ``base`` to ``target``.

        Both arguments name review points (or are :class:`ReviewPoint`
        handles) in this archive.  See :func:`export_handoff`.
        """
        return export_handoff(self, base, target, output)

    def import_handoff(self, package: Any, base: Any,
                       name: str) -> "HandoffImportInfo":
        """Register the new review point ``name`` from a package.

        See :func:`import_handoff`.
        """
        return import_handoff(self, package, base, name)

    # -- compaction ----------------------------------------------------------

    def _all_objects(self) -> Dict[str, str]:
        """Map every on-disk object hash to its full path."""
        objects: Dict[str, str] = {}
        try:
            shards = os.listdir(self._objects)
        except FileNotFoundError:
            return objects
        for shard in shards:
            shard_dir = os.path.join(self._objects, shard)
            if not os.path.isdir(shard_dir) or len(shard) != 2:
                continue
            for tail in os.listdir(shard_dir):
                objects[shard + tail] = os.path.join(shard_dir, tail)
        return objects

    def _live_set(self, state: Dict[str, Any],
                  review_docs: Iterable[Dict[str, Any]]) -> set:
        live = set()
        for entry in state["volumes"].values():
            for ref in entry["frames"].values():
                live.add(ref["hash"])
        for doc in review_docs:
            for entry in doc["volumes"].values():
                for ref in entry["frames"].values():
                    live.add(ref["hash"])
        return live

    def _load_all_reviews(self) -> List[Dict[str, Any]]:
        docs = []
        for path in self._list_review_files():
            with open(path, "r", encoding="utf-8") as f:
                docs.append(json.load(f))
        return docs

    def _clear_tmp(self) -> None:
        """Remove leftovers of writers that died mid-object/mid-metadata.

        Only call with the exclusive lock: any live writer would hold it, so
        every file found here is orphaned.  ``.obj`` spools come from killed
        frame writes; ``.json`` spools are the unpublished halves of a
        metadata rename.  Anything else in the staging directory is removed
        too, since nothing else is allowed to live there.
        """
        for name in os.listdir(self._tmp):
            with contextlib.suppress(FileNotFoundError):
                os.unlink(os.path.join(self._tmp, name))

    def compact(self, handoff: float = 0.25,
                on_phase: Optional[Callable[[str], None]] = None
                ) -> CompactResult:
        """Reclaim frame objects no current volume or review point uses.

        ``handoff`` is the maximum time, in seconds, spent in the unlocked
        middle phase offering the lock to a concurrent committer before
        reclaiming.  ``on_phase`` (when given) is called with ``"verify"``
        once the lock has been released for that middle phase.

        Live objects are never unlinked: review points and concurrent readers
        keep working throughout.  A crash at any point only leaves extra
        garbage for the next run; the next run always recomputes liveness
        from fresh metadata.
        """
        if handoff < 0:
            raise ValueError("handoff must be non-negative")

        # Phase A: exclusive snapshot of objects versus current references.
        with self._locked():
            state = self._load_state()
            reviews = self._load_all_reviews()
            all_objects = self._all_objects()
            live = self._live_set(state, reviews)

        # Phase B: no lock held.  Commits and review registration from other
        # processes complete here; live CAS objects are immutable, so merely
        # reading them cannot race with anyone.
        if on_phase is not None:
            on_phase("verify")
        for digest in live:
            path = self._object_path(digest)
            # A prior, interrupted compaction cannot have removed a live
            # object; this check mainly catches external disk corruption.
            if not os.path.exists(path):
                raise ArchiveError(
                    "live frame object %s is missing; aborting compaction"
                    % digest)
            if _hash_file(path) != digest:
                raise ArchiveError(
                    "live frame object %s is corrupt; aborting compaction"
                    % digest)

        # Offer the exclusive lock to a concurrent committer.  If nobody
        # wants it, proceed as soon as the budget elapses; if someone is
        # waiting, hand off and reacquire behind them.
        deadline = time.monotonic() + max(handoff, 0.0)
        contended = False
        while True:
            try:
                _flock(self._lockfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                _flock(self._lockfd, fcntl.LOCK_UN)
                if contended or time.monotonic() >= deadline:
                    break
                time.sleep(0.01)
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise
                contended = True
                time.sleep(0.01)

        # Phase C: lock again, recompute liveness from fresh metadata, and
        # delete only objects that are still unreferenced.
        with self._locked():
            state = self._load_state()
            reviews = self._load_all_reviews()
            fresh_objects = self._all_objects()
            fresh_live = self._live_set(state, reviews)
            before = len(fresh_objects)
            freed = 0
            removed = 0
            touched_dirs = set()
            for digest, path in fresh_objects.items():
                if digest in fresh_live:
                    continue
                try:
                    freed += os.stat(path).st_blocks * 512
                    os.unlink(path)
                except FileNotFoundError:
                    # Another compactor process removed it first.
                    continue
                removed += 1
                touched_dirs.add(os.path.dirname(path))
            for shard_dir in touched_dirs:
                _fsync_dir(shard_dir)
            self._clear_tmp()
            _fsync_dir(self._tmp)
            _fsync_dir(self.root)
            after = len(self._all_objects())
        return CompactResult(
            objects_before=before, objects_after=after, removed=removed,
            bytes_freed=freed, live_objects=len(fresh_live))


class ReviewPoint:
    """A handle on one registered, immutable review snapshot.

    Instances are obtained from :meth:`Archive.open_review`.  Every read
    reloads the snapshot under the archive's shared lock, so a point revoked
    in another process starts raising :class:`ReviewNotFound` immediately,
    while a live point keeps returning identical bytes for its whole life.
    """

    def __init__(self, archive: Archive, name: str) -> None:
        self._archive = archive
        self.name = name

    def _document(self) -> Dict[str, Any]:
        with self._archive._locked(shared=True):
            return self._archive._load_review(self.name)

    def info(self) -> ReviewInfo:
        doc = self._document()
        return self._archive._review_from_document(doc)

    def list_volumes(self) -> List[VolumeInfo]:
        return self.info().volumes

    def list_frames(self, point: str, volume: str) -> List[int]:
        key = _volume_key(point, volume)
        doc = self._document()
        entry = doc["volumes"].get(key)
        if entry is None:
            raise VolumeNotFound(point, volume)
        return sorted(int(seq) for seq in entry["frames"])

    def volume_protocol(self, point: str, volume: str) -> str:
        key = _volume_key(point, volume)
        doc = self._document()
        entry = doc["volumes"].get(key)
        if entry is None:
            raise VolumeNotFound(point, volume)
        return entry["protocol"]

    def read_frame(self, point: str, volume: str, seq: int) -> bytes:
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise ValueError("invalid frame sequence %r" % (seq,))
        key = _volume_key(point, volume)
        archive = self._archive
        with archive._locked(shared=True):
            doc = archive._load_review(self.name)
            entry = doc["volumes"].get(key)
            if entry is None:
                raise VolumeNotFound(point, volume)
            ref = entry["frames"].get(str(seq))
            if ref is None:
                raise FrameNotFound(point, volume, seq)
            return archive._read_object(ref["hash"], ref["size"])


# ---------------------------------------------------------------------------
# incremental handoff packages
# ---------------------------------------------------------------------------
#
# A handoff package carries one review point (the *target*) across a one-way,
# possibly short-reading byte stream.  It is built from a *base* review point
# in the sending archive and registered against a local base review point in
# the receiving archive.  Review-point names and local batch ids are never
# part of the match: the package records the base point's complete volume
# directory and per-frame content digests, and import compares exactly that.
#
# Package layout (big-endian integers)::
#
#     MAGIC (8) | version u16 | flags u16 | header_len u64 | header_sha256
#     header (JSON, header_len bytes)
#     body (raw frame bytes and delta payloads, header["body_length"] bytes)
#     body_sha256 (32) | body_len u64 | TAIL_MAGIC (8)
#
# Every frame record declares its body region and, optionally, copy ops from
# a base frame.  A record region or op that points outside its declared
# bounds is rejected as an invalid range; a checksum mismatch is rejected as
# corruption; a stream that ends early is rejected as truncation.  Import
# validates the entire package before publishing the target review point, so
# a rejected package never leaves a partial target or changes an existing
# review point.

HANDOFF_MAGIC = b"TP2HOF1\n"
HANDOFF_TAIL_MAGIC = b"TP2HEN1\n"
HANDOFF_FORMAT = "thriftpy2.handoff"
HANDOFF_VERSION = 1
_HANDOFF_MAX_HEADER = 64 * 1024 * 1024
_HANDOFF_MAX_BODY = 1 << 40
_HANDOFF_READ_CHUNK = 1024 * 1024
_DELTA_ANCHOR = 48
_DELTA_BLOCK = 4096
_DELTA_MIN_SPAN = 4096


@dataclass(frozen=True)
class HandoffInfo:
    """Outcome of writing one handoff package to a sink."""

    target: str
    base: str
    volumes: int
    frames: int
    raw_frames: int
    copied_frames: int
    delta_frames: int
    body_bytes: int
    package_bytes: int


@dataclass(frozen=True)
class HandoffImportInfo:
    """Outcome of registering one target review point from a package."""

    name: str
    base: str
    volumes: List[VolumeInfo]
    frames: int
    package_bytes: int


def _u16(value: int) -> bytes:
    return struct.pack(">H", value)


def _u64(value: int) -> bytes:
    return struct.pack(">Q", value)


def _read_u16(raw: bytes) -> int:
    return struct.unpack(">H", raw)[0]


def _read_u64(raw: bytes) -> int:
    return struct.unpack(">Q", raw)[0]


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode(
        "utf-8")


def _read_exact(stream: Any, size: int) -> bytes:
    """Read exactly ``size`` bytes from a stream whose reads may be short."""
    if size == 0:
        return b""
    chunks = []
    got = 0
    while got < size:
        chunk = stream.read(size - got)
        if chunk is None:
            raise HandoffFormatError("stream read() returned None")
        if isinstance(chunk, str):
            raise HandoffFormatError("stream is text, not binary")
        if not chunk:
            break
        chunks.append(chunk)
        got += len(chunk)
    if got < size:
        raise HandoffTruncated(size, got)
    return b"".join(chunks)


class _HandoffSink:
    """A write target that is either an in-memory buffer or a binary stream.

    A path is opened here and closed in :meth:`close`; an already-open file
    object supplied by the caller is flushed but left open.
    """

    def __init__(self, output: Any) -> None:
        self._buffer: Optional[bytearray] = None
        self._file = None
        self._owned = False
        if output is None:
            self._buffer = bytearray()
        elif hasattr(output, "write"):
            self._file = output
        else:
            self._file = open(os.fspath(output), "wb")
            self._owned = True

    def write(self, data: bytes) -> None:
        if self._buffer is not None:
            self._buffer.extend(data)
        else:
            self._file.write(data)

    def finish(self) -> Optional[bytes]:
        if self._file is not None:
            self._file.flush()
            return None
        return bytes(self._buffer or b"")

    def close(self) -> None:
        if self._owned and self._file is not None:
            self._file.close()


def _resolve_review(archive: "Archive", point: Any,
                    what: str) -> "ReviewPoint":
    if isinstance(point, ReviewPoint):
        return point
    if isinstance(point, str):
        return archive.open_review(point)
    raise ValueError("%s must be a review point name or ReviewPoint, got %r"
                     % (what, type(point).__name__))


def _review_document(archive: "Archive", point: Any,
                     what: str) -> Tuple["ReviewPoint", Dict[str, Any]]:
    review = _resolve_review(archive, point, what)
    return review, review._document()


def _manifest_from_review_document(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Canonical full directory: volume keys, protocol, seq -> digest."""
    volumes = []
    for key in sorted(doc["volumes"]):
        entry = doc["volumes"][key]
        point, volume = _split_key(key)
        frames = []
        for seq in sorted(int(s) for s in entry["frames"]):
            ref = entry["frames"][str(seq)]
            frames.append({"seq": seq, "size": int(ref["size"]),
                           "digest": ref["hash"]})
        volumes.append({
            "point": point, "volume": volume,
            "protocol": entry["protocol"], "frames": frames,
        })
    return {"volumes": volumes}


def _manifest_index(manifest: Dict[str, Any]
                    ) -> Dict[str, Dict[str, Any]]:
    index: Dict[str, Dict[str, Any]] = {}
    for vol in manifest["volumes"]:
        key = vol["point"] + "/" + vol["volume"]
        frames: Dict[int, Dict[str, Any]] = {}
        for frame in vol["frames"]:
            frames[int(frame["seq"])] = frame
        index[key] = {"protocol": vol["protocol"], "frames": frames}
    return index


def _describe_base_difference(expected: Dict[str, Any],
                              actual: Dict[str, Any]) -> str:
    """Explain the first directory/content difference, if any."""
    exp = _manifest_index(expected)
    act = _manifest_index(actual)
    for key in sorted(set(exp) | set(act)):
        if key not in act:
            return "volume %r is missing from the local base point" % key
        if key not in exp:
            return "volume %r is not part of the package base point" % key
        if exp[key]["protocol"] != act[key]["protocol"]:
            return "volume %r uses protocol %r locally, package expects %r" % (
                key, act[key]["protocol"], exp[key]["protocol"])
        exp_frames = exp[key]["frames"]
        act_frames = act[key]["frames"]
        for seq in sorted(set(exp_frames) | set(act_frames)):
            if seq not in act_frames:
                return "frame %d of volume %r is missing locally" % (seq, key)
            if seq not in exp_frames:
                return "frame %d of volume %r is not in the package base" % (
                    seq, key)
            if exp_frames[seq]["digest"] != act_frames[seq]["digest"]:
                return ("frame %d of volume %r has different content locally"
                        % (seq, key))
    return ""


class _LockedReviewReader:
    """Frame reader for a review point while the caller holds the lock.

    :class:`ReviewPoint` takes the archive lock on every read; using it from
    inside :meth:`Archive._locked` would nest ``flock`` on the same open file
    description and drop the outer exclusive lock to shared.  This reader
    resolves one already-loaded review document without touching the lock.
    """

    def __init__(self, archive: "Archive", name: str,
                 doc: Dict[str, Any]) -> None:
        self._archive = archive
        self.name = name
        self._doc = doc

    def read_frame(self, point: str, volume: str, seq: int) -> bytes:
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise ValueError("invalid frame sequence %r" % (seq,))
        key = _volume_key(point, volume)
        entry = self._doc["volumes"].get(key)
        if entry is None:
            raise VolumeNotFound(point, volume)
        ref = entry["frames"].get(str(seq))
        if ref is None:
            raise FrameNotFound(point, volume, seq)
        return self._archive._read_object(ref["hash"], ref["size"])


def _check_base(expected: Dict[str, Any], archive: "Archive",
                base: Any, *, locked: bool = False
                ) -> Tuple[Any, Dict[str, Any]]:
    """Compare the package base manifest with a local review point."""
    try:
        if locked:
            # Caller already holds the exclusive archive lock (``flock`` is
            # per open file description, so nesting it would downgrade the
            # outer lock); resolve the base without taking it again.
            name = base.name if isinstance(base, ReviewPoint) else base
            if not isinstance(name, str):
                raise ValueError(
                    "base point must be a review point name or ReviewPoint, "
                    "got %r" % type(base).__name__)
            doc = archive._load_review(name)
            review: Any = _LockedReviewReader(archive, name, doc)
        else:
            review, doc = _review_document(archive, base, "base point")
    except ReviewNotFound:
        raise HandoffBaseMismatch(
            "the named local base review point does not exist") from None
    actual = _manifest_from_review_document(doc)
    detail = _describe_base_difference(expected, actual)
    if detail:
        raise HandoffBaseMismatch(detail)
    return review, doc
    return review, doc


# -- delta encoding ---------------------------------------------------------

class _DeltaBuilder:
    """Anchor-based binary delta from one base frame to one target frame.

    The frame bodies in the target scenario are high-entropy, so a 48-byte
    anchor taken from the base frame is essentially unique in the target.
    Each anchor splits the remaining base/target spans; matching prefixes and
    suffixes at every split make a mid-body insertion and an unrelated
    mid-body replacement cost only their changed bytes.
    """

    def __init__(self, old: bytes, new: bytes) -> None:
        self._old = old
        self._new = new
        self._ov = memoryview(old)
        self._nv = memoryview(new)
        self._ops: List[Tuple[int, int, int]] = []

    def _equal(self, o0: int, o1: int, n0: int) -> bool:
        if o1 - o0 < 0 or n0 + (o1 - o0) > len(self._new):
            return False
        return self._ov[o0:o1] == self._nv[n0:n0 + (o1 - o0)]

    def _prefix(self, o0: int, o1: int, n0: int, n1: int) -> int:
        limit = min(o1 - o0, n1 - n0)
        pos = 0
        while pos + _DELTA_BLOCK <= limit and self._equal(
                o0 + pos, o0 + pos + _DELTA_BLOCK, n0 + pos):
            pos += _DELTA_BLOCK
        lo, hi = pos, min(limit, pos + _DELTA_BLOCK)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if self._equal(o0 + lo, o0 + mid, n0 + lo):
                lo = mid
            else:
                hi = mid - 1
        return lo

    def _suffix(self, o0: int, o1: int, n0: int, n1: int) -> int:
        limit = min(o1 - o0, n1 - n0)
        pos = 0
        while pos + _DELTA_BLOCK <= limit and self._equal(
                o1 - pos - _DELTA_BLOCK, o1 - pos, n1 - pos - _DELTA_BLOCK):
            pos += _DELTA_BLOCK
        lo, hi = pos, min(limit, pos + _DELTA_BLOCK)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if self._equal(o1 - mid, o1 - lo, n1 - mid):
                lo = mid
            else:
                hi = mid - 1
        return lo

    def _anchor(self, o0: int, o1: int, n0: int, n1: int) -> int:
        if o1 - o0 < _DELTA_ANCHOR or n1 - n0 < _DELTA_ANCHOR:
            return -1
        probe = o0 + (o1 - o0) // 2
        needle = self._old[probe:probe + _DELTA_ANCHOR]
        pos = self._new.find(needle, n0, n1)
        if pos < 0:
            return -1
        if self._new.find(needle, pos + 1, n1) >= 0:
            return -1
        return pos

    def build(self) -> List[Tuple[int, int, int]]:
        # Explicit stack so a frame with many change points cannot exhaust
        # the interpreter recursion limit.
        stack: List[Tuple[str, int, int, int, int]] = [
            ("seg", 0, len(self._old), 0, len(self._new))]
        while stack:
            kind, o0, o1, n0, n1 = stack.pop()
            if kind == "copy":
                self._ops.append((0, o0, o1))
                continue
            if kind == "payload":
                self._ops.append((1, o0, o1))
                continue
            if o0 == o1:
                if n1 > n0:
                    self._ops.append((1, n0, n1 - n0))
                continue
            if n0 == n1:
                continue
            prefix = self._prefix(o0, o1, n0, n1)
            if prefix:
                self._ops.append((0, o0, prefix))
                o0 += prefix
                n0 += prefix
            suffix = self._suffix(o0, o1, n0, n1)
            if suffix:
                o1 -= suffix
                n1 -= suffix
            middle: Optional[Tuple[int, int]] = None
            if o0 == o1:
                if n1 > n0:
                    self._ops.append((1, n0, n1 - n0))
            elif n0 == n1:
                pass
            elif o1 - o0 <= _DELTA_MIN_SPAN or n1 - n0 <= _DELTA_MIN_SPAN:
                self._ops.append((1, n0, n1 - n0))
            else:
                pos = self._anchor(o0, o1, n0, n1)
                if pos >= 0:
                    middle = (pos, o0 + (o1 - o0) // 2)
                else:
                    self._ops.append((1, n0, n1 - n0))
            if suffix:
                # Pushed first so it is processed after both middle halves;
                # ("copy", old_start, length) entries keep ``o1`` as a length.
                stack.append(("copy", o1, suffix, 0, 0))
            if middle is not None:
                pos, om = middle
                stack.append(("seg", om, o1, pos, n1))
                stack.append(("seg", o0, om, n0, pos))
        merged: List[Tuple[int, int, int]] = []
        for kind, start, length in self._ops:
            if length == 0:
                continue
            if merged and merged[-1][0] == kind and \
                    merged[-1][1] + merged[-1][2] == start:
                merged[-1] = (kind, merged[-1][1], merged[-1][2] + length)
            else:
                merged.append((kind, start, length))
        return merged


def _reconstruct(old: bytes, payload: bytes,
                 ops: Iterable[Tuple[int, int, int]]) -> bytes:
    out = bytearray()
    for kind, start, length in ops:
        if length < 0:
            raise HandoffInvalidRange("delta op has a negative length")
        source = old if kind == 0 else payload
        if start < 0 or start + length > len(source):
            raise HandoffInvalidRange("delta op points outside its source")
        out += source[start:start + length]
    return bytes(out)


def _delta_for(old: bytes, new: bytes
               ) -> Optional[Tuple[List[Tuple[int, int, int]], bytes]]:
    """Return (ops, payload) if a delta is smaller than the literal frame."""
    try:
        ops = _DeltaBuilder(old, new).build()
    except (MemoryError, OverflowError):
        return None
    payload = bytearray()
    encoded: List[Tuple[int, int, int]] = []
    for kind, start, length in ops:
        if kind == 0:
            encoded.append((0, start, length))
        else:
            if len(payload) + length > len(new):
                return None
            encoded.append((1, len(payload), length))
            payload += new[start:start + length]
    if len(payload) >= len(new):
        return None
    # Never emit a delta that does not reproduce the exact target bytes.
    if _reconstruct(old, bytes(payload), encoded) != new:
        return None
    return encoded, bytes(payload)


# -- export -----------------------------------------------------------------

def _prepare_export(archive: "Archive", base: Any, target: Any
                    ) -> Tuple[Dict[str, Any], Dict[str, Any], Any, Any]:
    base_review, base_doc = _review_document(archive, base, "base point")
    target_review, target_doc = _review_document(archive, target,
                                                 "target point")
    base_manifest = _manifest_from_review_document(base_doc)
    target_manifest = _manifest_from_review_document(target_doc)
    # The target must be a complete, independent directory; anything present
    # only in the base point is simply not listed and therefore cannot leak
    # into the receiver's new review point.
    return base_manifest, target_manifest, base_review, target_review


def _frame_order(manifest: Dict[str, Any]) -> List[Tuple[str, str, int, Any]]:
    order = []
    for vol in manifest["volumes"]:
        for frame in vol["frames"]:
            order.append((vol["point"], vol["volume"],
                          int(frame["seq"]), frame))
    return order


def _build_package(archive: "Archive", base: Any, target: Any,
                   sink: _HandoffSink) -> HandoffInfo:
    base_manifest, target_manifest, base_review, target_review = \
        _prepare_export(archive, base, target)
    base_index = _manifest_index(base_manifest)

    # A base frame with identical content can be referenced without bytes;
    # prefer a same-key frame so the reference is also cheap to resolve.
    digest_to_source: Dict[str, Tuple[str, str, int]] = {}
    for vol in base_manifest["volumes"]:
        for frame in vol["frames"]:
            digest_to_source.setdefault(
                frame["digest"],
                (vol["point"], vol["volume"], int(frame["seq"])))

    records: List[Dict[str, Any]] = []
    body_parts: List[bytes] = []
    body_offset = 0
    counts = {"raw": 0, "copy": 0, "delta": 0}
    total_frames = 0
    for point, volume, seq, frame in _frame_order(target_manifest):
        data = target_review.read_frame(point, volume, seq)
        size = len(data)
        digest = _sha256(data)
        if size != int(frame["size"]) or digest != frame["digest"]:
            raise ArchiveError(
                "frame %d of %s/%s changed while exporting"
                % (seq, point, volume))
        key = point + "/" + volume
        source = digest_to_source.get(digest)
        record: Dict[str, Any] = {
            "point": point, "volume": volume, "seq": seq,
            "size": size, "digest": digest,
        }
        delta = None
        if source is None:
            base_frame = base_index.get(key, {}).get("frames", {}).get(seq)
            if base_frame is not None:
                old = _read_base_frame(base_review, point, volume, seq,
                                       base_frame)
                delta = _delta_for(old, data)
        if source is not None:
            record.update(kind="copy", src=list(source), length=0,
                          offset=body_offset)
            counts["copy"] += 1
        elif delta is not None:
            ops, payload = delta
            record.update(kind="delta", src=[point, volume, seq],
                          length=len(payload), offset=body_offset,
                          ops=[[k, s, n] for k, s, n in ops])
            body_parts.append(payload)
            body_offset += len(payload)
            counts["delta"] += 1
        else:
            record.update(kind="raw", length=size, offset=body_offset)
            body_parts.append(data)
            body_offset += size
            counts["raw"] += 1
        records.append(record)
        total_frames += 1

    header = {
        "format": HANDOFF_FORMAT,
        "version": HANDOFF_VERSION,
        "base": base_manifest,
        "target": target_manifest,
        "frames": records,
        "body_length": body_offset,
    }
    header_bytes = _json_bytes(header)
    if len(header_bytes) > _HANDOFF_MAX_HEADER:
        raise HandoffInvalidRange("package header is too large")
    package_prefix = (
        HANDOFF_MAGIC + _u16(HANDOFF_VERSION) + _u16(0) +
        _u64(len(header_bytes)) + bytes.fromhex(_sha256(header_bytes)))
    body = b"".join(body_parts)
    package_tail = (bytes.fromhex(_sha256(body)) + _u64(len(body)) +
                    HANDOFF_TAIL_MAGIC)
    sink.write(package_prefix)
    sink.write(header_bytes)
    for part in body_parts:
        sink.write(part)
    sink.write(package_tail)

    return HandoffInfo(
        target=getattr(target, "name", str(target)),
        base=getattr(base, "name", str(base)),
        volumes=len(target_manifest["volumes"]),
        frames=total_frames,
        raw_frames=counts["raw"], copied_frames=counts["copy"],
        delta_frames=counts["delta"], body_bytes=len(body),
        package_bytes=len(package_prefix) + len(header_bytes) + len(body) +
        len(package_tail))


def _read_base_frame(base_review: "ReviewPoint", point: str, volume: str,
                     seq: int, frame: Dict[str, Any]) -> bytes:
    data = base_review.read_frame(point, volume, seq)
    if len(data) != int(frame["size"]) or _sha256(data) != frame["digest"]:
        raise HandoffBaseMismatch(
            "base frame %d of %s/%s changed while exporting"
            % (seq, point, volume))
    return data


def export_handoff(archive: "Archive", base: Any, target: Any,
                   output: Any = None) -> Union[bytes, HandoffInfo]:
    """Build a self-contained correction package between two review points.

    ``base`` and ``target`` are review-point names (or
    :class:`ReviewPoint` handles) in ``archive``.  With ``output=None`` the
    package bytes are returned; otherwise ``output`` is a binary file object
    or a path, the package is written there, and a :class:`HandoffInfo` is
    returned.  The package carries the target's complete volume directory,
    protocol labels, frame sequence numbers and exact Thrift frame bytes;
    frames already present verbatim in the base and changed frames are
    encoded as copies and deltas against the base so the package stays small
    even when the changed frames are large.
    """
    sink = _HandoffSink(output)
    try:
        info = _build_package(archive, base, target, sink)
        result = sink.finish()
    finally:
        sink.close()
    if output is None:
        return result if result is not None else b""
    return info


# -- import -----------------------------------------------------------------

class _HandoffPackage:
    """A fully parsed and structurally validated package."""

    def __init__(self, header: Dict[str, Any], body: Any,
                 body_length: int, package_bytes: int) -> None:
        self.header = header
        self.body = body
        self.body_length = body_length
        self.package_bytes = package_bytes
        self.base_manifest = header["base"]
        self.target_manifest = header["target"]
        self.records = header["frames"]


def _parse_header(raw: bytes) -> Dict[str, Any]:
    try:
        header = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise HandoffFormatError("header is not valid JSON") from None
    if not isinstance(header, dict):
        raise HandoffFormatError("header is not a JSON object")
    if header.get("format") != HANDOFF_FORMAT:
        raise HandoffFormatError("unsupported package format %r"
                                 % (header.get("format"),))
    if header.get("version") != HANDOFF_VERSION:
        raise HandoffFormatError("unsupported package version %r"
                                 % (header.get("version"),))
    body_length = header.get("body_length")
    if not isinstance(body_length, int) or isinstance(body_length, bool) \
            or body_length < 0 or body_length > _HANDOFF_MAX_BODY:
        raise HandoffInvalidRange("body_length %r is invalid" % (body_length,))
    base = header.get("base")
    target = header.get("target")
    records = header.get("frames")
    if not isinstance(base, dict) or not isinstance(target, dict) or \
            not isinstance(records, list):
        raise HandoffFormatError("header is missing base/target/frames")
    _validate_manifest(base, "base")
    _validate_manifest(target, "target")
    if not isinstance(records, list):
        raise HandoffFormatError("frame records must be a list")
    if len(records) > 1000000:
        raise HandoffInvalidRange("too many frame records")
    return header


def _validate_manifest(manifest: Dict[str, Any], what: str) -> None:
    volumes = manifest.get("volumes")
    if not isinstance(volumes, list):
        raise HandoffFormatError("%s manifest has no volumes list" % what)
    if len(volumes) > 1000000:
        raise HandoffInvalidRange("%s manifest has too many volumes" % what)
    for vol in volumes:
        if not isinstance(vol, dict):
            raise HandoffFormatError("%s volume entry is not an object" % what)
        for field_name in ("point", "volume", "protocol"):
            if not isinstance(vol.get(field_name), str) or \
                    not vol.get(field_name):
                raise HandoffFormatError(
                    "%s volume entry has an invalid %s"
                    % (what, field_name))
        frames = vol.get("frames")
        if not isinstance(frames, list):
            raise HandoffFormatError(
                "%s volume entry has no frames list" % what)
        seen = set()
        for frame in frames:
            if not isinstance(frame, dict):
                raise HandoffFormatError(
                    "%s frame entry is not an object" % what)
            seq = frame.get("seq")
            size = frame.get("size")
            digest = frame.get("digest")
            if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
                raise HandoffInvalidRange(
                    "%s frame has invalid seq %r" % (what, seq))
            if seq in seen:
                raise HandoffInvalidRange(
                    "%s frame seq %d is duplicated" % (what, seq))
            seen.add(seq)
            if not isinstance(size, int) or isinstance(size, bool) or \
                    size < 0 or size > _HANDOFF_MAX_BODY:
                raise HandoffInvalidRange(
                    "%s frame %d has invalid size %r" % (what, seq, size))
            if not isinstance(digest, str) or len(digest) != 64:
                raise HandoffInvalidRange(
                    "%s frame %d has an invalid digest" % (what, seq))


def _index_records(records: List[Dict[str, Any]],
                   base_index: Dict[str, Dict[str, Any]],
                   target_index: Dict[str, Dict[str, Any]],
                   body_length: int) -> Dict[str, Dict[str, Any]]:
    """Validate every declared range and return the record index."""
    by_key: Dict[str, Dict[int, Dict[str, Any]]] = {}
    covered = 0
    for record in records:
        if not isinstance(record, dict):
            raise HandoffInvalidRange("frame record is not an object")
        point = record.get("point")
        volume = record.get("volume")
        seq = record.get("seq")
        kind = record.get("kind")
        size = record.get("size")
        digest = record.get("digest")
        offset = record.get("offset")
        length = record.get("length")
        if not isinstance(point, str) or not isinstance(volume, str) or \
                not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
            raise HandoffInvalidRange("frame record has an invalid identity")
        if kind not in ("raw", "copy", "delta"):
            raise HandoffInvalidRange(
                "frame %s/%s#%s has invalid kind %r"
                % (point, volume, seq, kind))
        if not isinstance(size, int) or isinstance(size, bool) or size < 0 or \
                size > _HANDOFF_MAX_BODY:
            raise HandoffInvalidRange(
                "frame %s/%s#%s has invalid size %r"
                % (point, volume, seq, size))
        if not isinstance(digest, str) or len(digest) != 64:
            raise HandoffInvalidRange(
                "frame %s/%s#%s has an invalid digest"
                % (point, volume, seq))
        if not isinstance(offset, int) or isinstance(offset, bool) or \
                offset < 0 or offset > body_length:
            raise HandoffInvalidRange(
                "frame %s/%s#%s has an out-of-range body offset"
                % (point, volume, seq))
        if not isinstance(length, int) or isinstance(length, bool) or \
                length < 0 or offset + length > body_length:
            raise HandoffInvalidRange(
                "frame %s/%s#%s has an out-of-range body length"
                % (point, volume, seq))
        key = point + "/" + volume
        if key not in target_index:
            raise HandoffInvalidRange(
                "frame %s/%s#%s is not part of the target directory"
                % (point, volume, seq))
        target_frame = target_index[key]["frames"].get(seq)
        if target_frame is None:
            raise HandoffInvalidRange(
                "frame %s/%s#%s is not listed in the target directory"
                % (point, volume, seq))
        if int(target_frame["size"]) != size or \
                target_frame["digest"] != digest:
            raise HandoffCorrupt(
                "frame %s/%s#%s disagrees with the target directory"
                % (point, volume, seq))
        by_key.setdefault(key, {})[seq] = record
        if kind == "copy":
            if length != 0:
                raise HandoffInvalidRange(
                    "copy frame %s/%s#%s must not carry body bytes"
                    % (point, volume, seq))
            source = _resolve_record_source(
                record, base_index, point, volume, seq)
            if source is None:
                raise HandoffInvalidRange(
                    "copy frame %s/%s#%s names an unknown base frame"
                    % (point, volume, seq))
            if int(source[3]["size"]) != size or \
                    source[3]["digest"] != digest:
                raise HandoffCorrupt(
                    "copy frame %s/%s#%s does not match its base source"
                    % (point, volume, seq))
        elif kind == "raw":
            if length != size:
                raise HandoffInvalidRange(
                    "raw frame %s/%s#%s declares length %d for %d bytes"
                    % (point, volume, seq, length, size))
        else:
            ops = record.get("ops")
            if not isinstance(ops, list):
                raise HandoffInvalidRange(
                    "delta frame %s/%s#%s has no ops list"
                    % (point, volume, seq))
            source = _resolve_record_source(
                record, base_index, point, volume, seq)
            if source is None:
                raise HandoffInvalidRange(
                    "delta frame %s/%s#%s names an unknown base frame"
                    % (point, volume, seq))
            total = 0
            for op in ops:
                if not isinstance(op, list) or len(op) != 3:
                    raise HandoffInvalidRange(
                        "delta frame %s/%s#%s has a malformed op"
                        % (point, volume, seq))
                op_kind, op_start, op_length = op
                if not isinstance(op_kind, int) or op_kind not in (0, 1):
                    raise HandoffInvalidRange(
                        "delta frame %s/%s#%s has an invalid op kind"
                        % (point, volume, seq))
                if not isinstance(op_start, int) or isinstance(
                        op_start, bool) or op_start < 0:
                    raise HandoffInvalidRange(
                        "delta frame %s/%s#%s has a negative op offset"
                        % (point, volume, seq))
                if not isinstance(op_length, int) or isinstance(
                        op_length, bool) or op_length < 0:
                    raise HandoffInvalidRange(
                        "delta frame %s/%s#%s has a negative op length"
                        % (point, volume, seq))
                limit = length if op_kind == 1 else int(source[3]["size"])
                if op_start + op_length > limit:
                    raise HandoffInvalidRange(
                        "delta frame %s/%s#%s has an op outside its source"
                        % (point, volume, seq))
                total += op_length
            if total != size:
                raise HandoffInvalidRange(
                    "delta frame %s/%s#%s reconstructs %d bytes, not %d"
                    % (point, volume, seq, total, size))
        covered += length
    if covered != body_length:
        raise HandoffInvalidRange(
            "frame records cover %d body bytes, header declares %d"
            % (covered, body_length))
    for key, expected in target_index.items():
        got = set(by_key.get(key, {}))
        want = set(expected["frames"])
        if got != want:
            missing = sorted(want - got)
            extra = sorted(got - want)
            raise HandoffInvalidRange(
                "volume %r frame records do not match the target directory "
                "(missing %r, unexpected %r)" % (key, missing, extra))
    # Volumes with no frames cannot be represented; the target manifest must
    # not claim any either.
    return {key: frames for key, frames in by_key.items()}


def _resolve_record_source(record: Dict[str, Any],
                           base_index: Dict[str, Dict[str, Any]],
                           point: str, volume: str,
                           seq: int) -> Optional[Tuple[str, str, int,
                                                      Dict[str, Any]]]:
    """Resolve a copy/delta ``src`` reference; return identity and metadata."""
    source = record.get("src")
    if not isinstance(source, list) or len(source) != 3:
        return None
    s_point, s_volume, s_seq = source
    if not isinstance(s_point, str) or not isinstance(s_volume, str) or \
            not isinstance(s_seq, int) or isinstance(s_seq, bool) or s_seq < 0:
        return None
    entry = base_index.get(s_point + "/" + s_volume)
    if entry is None:
        return None
    frame = entry["frames"].get(s_seq)
    if frame is None:
        return None
    return s_point, s_volume, s_seq, frame


def _open_package(package: Any) -> _HandoffPackage:
    """Read and validate a package from bytes or a forward-only stream.

    The whole body is spooled locally and all structural checks run before
    the caller touches the archive.  A caller-supplied stream is never
    closed; the internal spool is closed by the caller.
    """
    if isinstance(package, (bytes, bytearray, memoryview)):
        stream: Any = io.BytesIO(bytes(package))
    elif hasattr(package, "read"):
        stream = package
    else:
        raise TypeError("package must be bytes or a binary stream")

    prefix = _read_exact(stream, len(HANDOFF_MAGIC))
    if prefix != HANDOFF_MAGIC:
        raise HandoffFormatError("bad package magic")
    fixed = _read_exact(stream, 2 + 2 + 8 + 32)
    version = _read_u16(fixed[0:2])
    # fixed[2:4] is reserved flags and must be zero.
    if _read_u16(fixed[2:4]) != 0:
        raise HandoffFormatError("unsupported package flags")
    if version != HANDOFF_VERSION:
        raise HandoffFormatError("unsupported package version %d" % version)
    header_length = _read_u64(fixed[4:12])
    header_digest = fixed[12:44]
    if header_length <= 0 or header_length > _HANDOFF_MAX_HEADER:
        raise HandoffInvalidRange("header_length %d is invalid"
                                  % header_length)
    header_bytes = _read_exact(stream, header_length)
    if hashlib.sha256(header_bytes).digest() != header_digest:
        raise HandoffCorrupt("header checksum does not match")
    header = _parse_header(header_bytes)
    body_length = header["body_length"]

    spool = tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024)
    digest = hashlib.sha256()
    remaining = body_length
    try:
        while remaining:
            chunk = stream.read(min(_HANDOFF_READ_CHUNK, remaining))
            if chunk is None:
                raise HandoffFormatError("stream read() returned None")
            if isinstance(chunk, str):
                raise HandoffFormatError("stream is text, not binary")
            if not chunk:
                raise HandoffTruncated(body_length, body_length - remaining)
            spool.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
        tail = _read_exact(stream, 32 + 8 + len(HANDOFF_TAIL_MAGIC))
        body_digest = tail[:32]
        declared_body = _read_u64(tail[32:40])
        tail_magic = tail[40:]
        if declared_body != body_length:
            raise HandoffInvalidRange(
                "package tail declares %d body bytes, header declares %d"
                % (declared_body, body_length))
        if tail_magic != HANDOFF_TAIL_MAGIC:
            raise HandoffCorrupt("package tail marker does not match")
        if digest.digest() != body_digest:
            raise HandoffCorrupt("body checksum does not match")

        base_index = _manifest_index(header["base"])
        target_index = _manifest_index(header["target"])
        _index_records(header["frames"], base_index, target_index,
                       body_length)
        spool.seek(0)
        package_bytes = (len(HANDOFF_MAGIC) + 12 + 32 + header_length +
                         body_length + 32 + 8 + len(HANDOFF_TAIL_MAGIC))
        return _HandoffPackage(
            header, spool, body_length, package_bytes)
    except BaseException:
        spool.close()
        raise


def _read_body(spool: Any, offset: int, length: int) -> bytes:
    spool.seek(offset)
    data = spool.read(length)
    if len(data) != length:
        raise HandoffTruncated(length, len(data))
    return data


def _reconstruct_records(package: _HandoffPackage, archive: "Archive",
                         base: Any) -> Iterator[Tuple[str, str,
                                                      int, bytes]]:
    base_index = _manifest_index(package.base_manifest)
    for record in package.records:
        point = record["point"]
        volume = record["volume"]
        seq = record["seq"]
        kind = record["kind"]
        size = record["size"]
        if kind == "raw":
            data = _read_body(package.body, record["offset"], size)
        else:
            source = _resolve_record_source(record, base_index, point,
                                            volume, seq)
            if source is None:  # already validated, defensive only
                raise HandoffInvalidRange(
                    "frame %s/%s#%d names an unknown base frame"
                    % (point, volume, seq))
            s_point, s_volume, s_seq, _s_frame = source
            try:
                old = base.read_frame(s_point, s_volume, s_seq)
            except (ReviewNotFound, VolumeNotFound, FrameNotFound):
                raise HandoffBaseMismatch(
                    "local base point cannot supply frame %s/%s#%d"
                    % (s_point, s_volume, s_seq)) from None
            if _sha256(old) != _s_frame["digest"]:
                raise HandoffBaseMismatch(
                    "local base frame %s/%s#%d has different content"
                    % (s_point, s_volume, s_seq))
            if kind == "copy":
                data = old
            else:
                payload = _read_body(package.body, record["offset"],
                                     record["length"])
                ops = [(int(k), int(s), int(n)) for k, s, n in record["ops"]]
                data = _reconstruct(old, payload, ops)
        if len(data) != size or _sha256(data) != record["digest"]:
            raise HandoffCorrupt(
                "frame %s/%s#%d does not match its declared digest"
                % (point, volume, seq))
        yield point, volume, seq, data


def import_handoff(archive: "Archive", package: Any, base: Any,
                   name: str) -> HandoffImportInfo:
    """Register one new named review point from a handoff package.

    ``package`` is the complete package as bytes or as a forward-only binary
    stream whose ``read`` may return short.  ``base`` names a local review
    point (or is a :class:`ReviewPoint`) whose complete volume directory and
    frame bytes must equal the package's recorded base point; names, local
    batch ids and frame lengths alone are not used for matching.  ``name`` is
    the new local review-point name.

    The package is validated in full before anything is published.  On
    truncation, invalid declared ranges or corrupted content the appropriate
    :class:`HandoffError` subclass is raised and the archive's current state
    and existing review points are untouched, so the caller can retry with a
    complete package on a fresh stream.
    """
    _validate_name(name, "review point name")
    parsed = _open_package(package)
    try:
        # Verify against the local base point before writing any bytes.
        base_review, _base_doc = _check_base(parsed.base_manifest, archive,
                                            base)
        # A complete verification pass: every frame is reconstructed and
        # checked against its declared digest before the archive is touched.
        # Only the package spool and the (immutable) base point are read, so
        # no lock is held while large deltas are applied.
        for _point, _volume, _seq, _data in _reconstruct_records(
                parsed, archive, base_review):
            pass

        # Write objects and publish the review file under one exclusive lock.
        # Objects are content-addressed and invisible to readers until a
        # review references them; holding the lock across the write also
        # prevents a concurrent compaction (which sees fresh metadata) from
        # reclaiming an object written for this still-unpublished point.
        review_path = archive._review_path(name)
        with archive._locked():
            if os.path.exists(review_path):
                raise ReviewAlreadyExists(name)
            # Re-check the base under the exclusive lock: a concurrent
            # revoke/commit must not let a stale base match slip through.
            _check_base(parsed.base_manifest, archive, base, locked=True)
            for _point, _volume, _seq, data in _reconstruct_records(
                    parsed, archive, base_review):
                archive._write_object(data)
            state = archive._load_state()
            volumes: Dict[str, Dict[str, Any]] = {}
            for vol in parsed.target_manifest["volumes"]:
                key = _volume_key(vol["point"], vol["volume"])
                volumes[key] = {
                    "protocol": vol["protocol"], "frames": {},
                    "batch": state["next_batch"] - 1,
                }
            for record in parsed.records:
                point = record["point"]
                volume = record["volume"]
                key = _volume_key(point, volume)
                volumes[key]["frames"][str(record["seq"])] = {
                    "hash": record["digest"], "size": record["size"],
                }
            doc = {
                "version": _METADATA_VERSION,
                "name": name,
                "batch": state["next_batch"] - 1,
                "volumes": volumes,
            }
            archive._atomic_write_json(archive._reviews, review_path, doc)
        info = archive._review_from_document(doc)
        return HandoffImportInfo(
            name=name,
            base=getattr(base, "name", str(base)),
            volumes=info.volumes,
            frames=len(parsed.records),
            package_bytes=parsed.package_bytes)
    finally:
        parsed.body.close()


def open_archive(root: str) -> Archive:
    """Open (creating if needed) the archive stored in directory ``root``.

    Several processes may open the same root; every operation is serialised
    by an advisory lock inside the directory.  Close the returned archive
    (or use it as a context manager) to release the lock.
    """
    return Archive(root)
