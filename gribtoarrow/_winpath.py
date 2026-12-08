"""Windows only: start up work that has to happen before the compiled module and pyarrow's timezone code are used.

* eccodes / libaec DLLs. Python 3.8+ does not search PATH for the DLLs a compiled module imports. Release wheels do not need
  this (delvewheel vendors the DLLs and patches ``__init__`` to add them), but a build made against an eccodes in some
  prefix (``pip install .`` / ``uv sync``) does. Set ``GRIBTOARROW_DLL_DIRS`` to that prefix's ``bin`` directory (several are
  separated by ``os.pathsep``) before importing gribtoarrow.
* Timezone database. pyarrow has none on Windows (it looks in ``%USERPROFILE%\\Downloads\\tzdata``), so
  ``timezones.to_local`` and ``local_time`` would fail. The package carries the IANA database in ``_tzdata`` (refresh it
  with ``scripts/update_tzdata.sh``) and pyarrow is pointed at it. Call ``pyarrow.set_timezone_db_path`` afterwards to use
  another one.
"""

import os
import sys

if sys.platform == "win32":
    for _dir in filter(
        None, os.environ.get("GRIBTOARROW_DLL_DIRS", "").split(os.pathsep)
    ):
        if os.path.isdir(_dir):
            os.add_dll_directory(_dir)

    import pyarrow as _pa

    _tzdata = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_tzdata")
    if os.path.isdir(_tzdata) and hasattr(_pa, "set_timezone_db_path"):
        _pa.set_timezone_db_path(_tzdata)
