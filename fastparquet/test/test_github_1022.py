import datetime
import os

import numpy as np
import pandas as pd
import pytest

import fastparquet
from fastparquet import parquet_thrift as pt
from fastparquet.converted_types import convert
from fastparquet.encoding import read_plain
from .util import tempdir


def test_date_conversion_outside_nanosecond_range():
    """DATE values outside 1677-2262 must not wrap around (issue #1022)."""
    schema = pt.SchemaElement(
        type=pt.Type.INT32,
        name="d",
        converted_type=pt.ConvertedType.DATE,
    )
    dates = [
        datetime.date(1227, 3, 29),
        datetime.date(2020, 1, 1),
        datetime.date(3000, 1, 1),
    ]
    epoch = datetime.date(1970, 1, 1)
    days = np.array([(d - epoch).days for d in dates], dtype="int32")
    result = convert(days, schema)
    assert [str(x)[:10] for x in result] == ["1227-03-29", "2020-01-01", "3000-01-01"]


def test_read_date_outside_nanosecond_range(tempdir):
    """Read pyarrow DATE columns whose values leave the nanosecond range."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    dates = [
        datetime.date(1227, 3, 29),
        datetime.date(2020, 1, 1),
        datetime.date(3000, 1, 1),
    ]
    fn = os.path.join(tempdir, "dates.parquet")
    pq.write_table(pa.table({"d": pa.array(dates, pa.date32())}), fn)
    out = fastparquet.ParquetFile(fn).to_pandas()["d"]
    assert out.tolist() == [pd.Timestamp(d) for d in dates]


@pytest.mark.parametrize("use_dictionary", [False, True])
@pytest.mark.parametrize("compression", ["none", "snappy"])
def test_fixed_len_byte_array_keeps_trailing_zeros(
    tempdir, use_dictionary, compression
):
    """FIXED_LEN_BYTE_ARRAY values keep all their bytes (issue #1022)."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    values = [b"ab\x00\x00", b"\x00\x00\x00\x00", b"\x01\x00\x02\x00"]
    fn = os.path.join(tempdir, "flba.parquet")
    table = pa.table({"f": pa.array(values, pa.binary(4))})
    pq.write_table(table, fn, use_dictionary=use_dictionary, compression=compression)
    out = fastparquet.ParquetFile(fn).to_pandas()["f"].tolist()
    assert out == values


def test_interval_conversion_from_fixed_len_byte_array():
    schema = pt.SchemaElement(
        type=pt.Type.FIXED_LEN_BYTE_ARRAY,
        name="i",
        converted_type=pt.ConvertedType.INTERVAL,
        type_length=12,
    )
    raw = np.array([(1, 2, 3), (4, 5, 6)], dtype="<u4").tobytes()
    values = read_plain(raw, pt.Type.FIXED_LEN_BYTE_ARRAY, 2, width=12)
    assert convert(values, schema).tolist() == [[1, 2, 3], [4, 5, 6]]
    assert convert(np.array([raw[:12], raw[12:]], dtype="S12"), schema).tolist() == [
        [1, 2, 3],
        [4, 5, 6],
    ]


def test_fixed_len_byte_array_uuid_keeps_trailing_zeros(tempdir):
    """A UUID whose last byte is zero still reads as 16 bytes (issue #1022)."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    if not hasattr(pa, "uuid"):
        pytest.skip("pyarrow has no uuid type")
    import uuid

    expected = uuid.UUID("12345678-1234-5678-1234-567812345600")
    fn = os.path.join(tempdir, "uuid.parquet")
    pq.write_table(pa.table({"u": pa.array([expected.bytes], pa.uuid())}), fn)
    out = fastparquet.ParquetFile(fn).to_pandas()["u"][0]
    assert len(out) == 16
    assert out == expected.bytes
