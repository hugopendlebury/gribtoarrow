"""Windows only: lets a development build find the eccodes / libaec DLLs.

Python 3.8+ does not search PATH for the DLLs a compiled module imports. Release wheels do not need this
(delvewheel vendors the DLLs and patches ``__init__`` to add them), but a build made against an eccodes in some
prefix (``pip install .`` / ``uv sync``) does. Set ``GRIBTOARROW_DLL_DIRS`` to that prefix's ``bin`` directory
(several are separated by ``os.pathsep``) before importing gribtoarrow.
"""

import os
import sys

if sys.platform == "win32":
    for _dir in filter(
        None, os.environ.get("GRIBTOARROW_DLL_DIRS", "").split(os.pathsep)
    ):
        if os.path.isdir(_dir):
            os.add_dll_directory(_dir)
