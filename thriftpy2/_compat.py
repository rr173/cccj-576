"""
    thriftpy2._compat
    ~~~~~~~~~~~~~

    py2/py3 compatibility support.
"""

import os
import platform
import sys

PYPY = "__pypy__" in sys.modules

UNIX = platform.system() in ("Linux", "Darwin")

# Cython accelerators are used whenever an interpreter supports them, unless
# explicitly disabled. Setting THRIFTPY2_NO_CYTHON=1 forces the pure Python
# implementations, which is useful when the compiled extensions cannot be
# built (for example, no Python development headers are available).
_NO_CYTHON = os.environ.get("THRIFTPY2_NO_CYTHON", "").lower() in (
    "1", "true", "yes", "on")
CYTHON = not PYPY and not _NO_CYTHON
