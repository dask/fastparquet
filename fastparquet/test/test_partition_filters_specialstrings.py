
import datetime as dt
import os
import shutil
import string
import sys

import numpy as np
import pandas as pd
import pytest
try:
    from pandas.tslib import Timestamp
except ImportError:
    from pandas import Timestamp

from fastparquet import write, ParquetFile
from .util import tempdir


def frame_symbol_dtTrade_type_strike(days=1 * 252,
                       start_date=dt.datetime(2005, 1, 1, hour=0, minute=0, second=0),
                       symbols=['SPY', 'FB', 'TLT'],
                       numbercolumns=1):
    base = start_date
    date_list = [base + dt.timedelta(days=x) for x in range(0, days)]
    tuple_list = []
    for x in symbols:
        for y in date_list:
            tuple_list.append((x, y.year, pd.Timestamp(y)))
    index = pd.MultiIndex.from_tuples(tuple_list, names=('symbol', 'year', 'dtTrade'))
    np.random.seed(seed=0)
    df = pd.DataFrame(np.random.randn(index.size, numbercolumns),
                      index=index, columns=[x for x in string.ascii_uppercase[0:numbercolumns]])
    return df


@pytest.mark.parametrize('input_symbols,input_days,file_scheme,input_columns,'
                         'partitions,filters',
                         [
                             # (['NOW', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['now', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['TODAY', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['VIX*', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['QQQ*', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['QQQ!', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['Q%QQ', 'SPY', 'VIX'], 2 * 252, 'hive', 2,
                             #  ['symbol', 'year'], [('symbol', '==', 'SPY')]),
                             # (['NOW', 'SPY', 'VIX'], 10, 'hive', 2,
                             #  ['symbol', 'dtTrade'], [('symbol', '==', 'SPY')]),
                             (['NOW', 'SPY', 'VIX'], 10, 'hive', 2,
                              ['symbol', 'dtTrade'],
                              [('dtTrade', '==',
                                '2005-01-02 00:00:00')]),
                             (['NOW', 'SPY', 'VIX'], 10, 'hive', 2,
                              ['symbol', 'dtTrade'],
                              [('dtTrade', '==',
                                pd.to_datetime('2005-01-02 00:00:00'))]),
                         ]
                         )
def test_frame_write_read_verify(tempdir, input_symbols, input_days,
                                 file_scheme,
                                 input_columns, partitions, filters):
    if os.name == 'nt':
        pytest.xfail("Partitioning folder names contain special characters which are not supported on Windows")

    # Generate Temp Director for parquet Files
    fdir = str(tempdir)
    fname = os.path.join(fdir, 'test')

    # Generate Test Input Frame
    input_df = frame_symbol_dtTrade_type_strike(days=input_days,
                                                symbols=input_symbols,
                                                numbercolumns=input_columns)
    input_df.reset_index(inplace=True)
    write(fname, input_df, partition_on=partitions, file_scheme=file_scheme,
          compression='SNAPPY')

    # Read Back Whole Parquet Structure
    output_df = ParquetFile(fname).to_pandas()
    for col in output_df.columns:
        assert col in input_df.columns.values
    assert len(input_df) == len(output_df)

    # Read with filters
    filtered_output_df = ParquetFile(fname).to_pandas(filters=filters)

    # Filter Input Frame to Match What Should Be Expected from parquet read
    # Handle either string or non-string inputs / works for timestamps
    filtered_input_df = input_df
    for name, operator, value in filters:
        filtered_input_df = filtered_input_df[filtered_input_df[name] == value]

    # Check to Ensure Columns Match
    for col in filtered_output_df.columns:
        assert col in filtered_input_df.columns.values
    # Check to Ensure Number of Rows Match
    assert len(filtered_input_df) == len(filtered_output_df)

    # Clean Up
    shutil.rmtree(fdir, ignore_errors=True)


SEPARATOR_VALUES = ['America/New_York', 'Europe/London', 'x=y', '50%',
                    'a\\b', 'plain']


def test_partition_values_with_separators_roundtrip(tempdir):
    # "/", "\", "=" and "%" in a partition value must not create extra
    # directory levels or get cut off when the dataset is read back
    df = pd.DataFrame({'key': SEPARATOR_VALUES,
                       'val': range(len(SEPARATOR_VALUES))})
    write(tempdir, df, file_scheme='hive', partition_on=['key'])

    subdirs = sorted(d for d in os.listdir(tempdir)
                     if os.path.isdir(os.path.join(tempdir, d)))
    assert len(subdirs) == len(SEPARATOR_VALUES)
    for d in subdirs:
        assert os.listdir(os.path.join(tempdir, d)) == ['part.0.parquet']

    pf = ParquetFile(tempdir)
    assert pf.file_scheme == 'hive'
    assert sorted(pf.cats['key']) == sorted(SEPARATOR_VALUES)
    out = pf.to_pandas().sort_values('val')
    assert out['key'].astype(str).tolist() == SEPARATOR_VALUES


def test_partition_values_with_separators_filter(tempdir):
    df = pd.DataFrame({'key': SEPARATOR_VALUES,
                       'val': range(len(SEPARATOR_VALUES))})
    write(tempdir, df, file_scheme='hive', partition_on=['key'])

    out = ParquetFile(tempdir).to_pandas(
        filters=[('key', '==', 'America/New_York')])
    assert out['key'].astype(str).tolist() == ['America/New_York']
    assert out['val'].tolist() == [0]


def test_partition_values_with_separators_overwrite(tempdir):
    df = pd.DataFrame({'key': ['America/New_York', 'Europe/London'],
                       'val': [1, 2]})
    write(tempdir, df, file_scheme='hive', partition_on=['key'])
    df2 = pd.DataFrame({'key': ['America/New_York'], 'val': [10]})
    write(tempdir, df2, file_scheme='hive', partition_on=['key'],
          append='overwrite')

    out = ParquetFile(tempdir).to_pandas().sort_values('val')
    assert out['key'].astype(str).tolist() == ['Europe/London',
                                               'America/New_York']
    assert out['val'].tolist() == [2, 10]


def test_read_escaped_partition_values_from_pyarrow(tempdir):
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')
    df = pd.DataFrame({'key': ['America/New_York', 'a b', 'x=y'],
                       'val': [1, 2, 3]})
    pq.write_to_dataset(pa.Table.from_pandas(df, preserve_index=False),
                        root_path=tempdir, partition_cols=['key'])

    out = ParquetFile(tempdir).to_pandas().sort_values('val')
    assert out['key'].astype(str).tolist() == ['America/New_York', 'a b',
                                               'x=y']


def test_drill_partition_values_with_separators_roundtrip(tempdir):
    df = pd.DataFrame({'key': SEPARATOR_VALUES,
                       'val': range(len(SEPARATOR_VALUES))})
    write(tempdir, df, file_scheme='drill', partition_on=['key'])

    subdirs = sorted(d for d in os.listdir(tempdir)
                     if os.path.isdir(os.path.join(tempdir, d)))
    assert len(subdirs) == len(SEPARATOR_VALUES)
    for d in subdirs:
        assert os.listdir(os.path.join(tempdir, d)) == ['part.0.parquet']

    pf = ParquetFile(tempdir)
    assert pf.file_scheme == 'drill'
    assert sorted(pf.cats['dir0']) == sorted(SEPARATOR_VALUES)
    out = pf.to_pandas().sort_values('val')
    assert out['dir0'].astype(str).tolist() == SEPARATOR_VALUES
