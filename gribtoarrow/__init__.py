from importlib.metadata import version, PackageNotFoundError

try:
    __version__ = version("gribtoarrow")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

# pyarrow must be imported before the extension so its shared libraries are loaded.
import pyarrow as pa
from gribtoarrow.gribtoarrow import *
