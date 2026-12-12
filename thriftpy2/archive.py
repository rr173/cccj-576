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
import json
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, Iterator, List, Tuple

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


def open_archive(root: str) -> Archive:
    """Open (creating if needed) the archive stored in directory ``root``.

    Several processes may open the same root; every operation is serialised
    by an advisory lock inside the directory.  Close the returned archive
    (or use it as a context manager) to release the lock.
    """
    return Archive(root)
