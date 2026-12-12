"""What the installed pyarrow gives back when it reads a Parquet file, for tests that compare types.

pyarrow 20 restores the index width of a dictionary column from the Arrow schema stored in the file
(``dictionary<int8, string>`` stays int8); earlier versions read every dictionary with int32 indices. The files are the
same: only what reading them gives differs.
"""

import pyarrow as pa

READS_DICTIONARY_WIDTH = int(pa.__version__.split(".")[0]) >= 20


def as_read(type_: pa.DataType) -> pa.DataType:
    """``type_`` as the installed pyarrow reads a column of it back from Parquet."""
    if pa.types.is_dictionary(type_) and not READS_DICTIONARY_WIDTH:
        return pa.dictionary(pa.int32(), type_.value_type, type_.ordered)
    return type_


def read_types(schema: pa.Schema) -> list[pa.DataType]:
    """The types of ``schema`` as the installed pyarrow reads them back from Parquet."""
    return [as_read(t) for t in schema.types]
