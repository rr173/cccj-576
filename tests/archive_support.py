"""Shared helpers for the archive test-suite.

The archive module itself depends only on the Python standard library.  A
normal thriftpy2 installation exposes it as ``thriftpy2.archive``; this
environment happens to lack the *ply* parser dependency that the package
``__init__`` pulls in, so fall back to loading the module straight from its
file when the package import fails.  Both paths execute the same code.
"""

import importlib.util
import os
import sys

ARCHIVE_PY = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "thriftpy2", "archive.py")


def load_archive_module():
    try:
        from thriftpy2 import archive  # type: ignore
        return archive
    except ModuleNotFoundError as exc:
        if exc.name != "ply":
            raise
    name = "thriftpy2_archive_under_test"
    spec = importlib.util.spec_from_file_location(name, ARCHIVE_PY)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def du_bytes(root):
    """Allocated blocks under root, mirroring the archive's own accounting."""
    total = 0
    for dirpath, dirnames, filenames in os.walk(root):
        total += os.stat(dirpath).st_blocks * 512
        for name in filenames:
            total += os.lstat(os.path.join(dirpath, name)).st_blocks * 512
    return total


def open_deleted_size(root):
    """Bytes held by open-but-deleted files of processes using ``root``.

    Scans /proc/*/fd for deleted links inside the archive; the archive must
    never keep unlinked frame files open, so tests expect this to stay zero.
    """
    total = 0
    root = os.path.abspath(root)
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        fd_dir = os.path.join("/proc", pid, "fd")
        try:
            fds = os.listdir(fd_dir)
        except OSError:
            continue
        for fd in fds:
            try:
                target = os.readlink(os.path.join(fd_dir, fd))
            except OSError:
                continue
            if target.startswith(root) and " (deleted)" in target:
                try:
                    total += os.fstat(
                        os.open(os.path.join(fd_dir, fd), os.O_RDONLY)
                    ).st_blocks * 512
                except OSError:
                    pass
    return total
