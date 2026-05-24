import pyarrow as pa
from mini_snow.stats import compute_stats, ColumnStats


def test_compute_stats_basic():
    # single integer column table
    table = pa.table({"a": [1, 2, 3, 4, 5]})
    result = compute_stats(table)

    assert isinstance(result, dict)
    assert set(result.keys()) == {"a"}

    stats = result["a"]
    assert isinstance(stats, ColumnStats)
    assert stats.min_value == 1
    assert stats.max_value == 5
    assert stats.null_count == 0


def test_compute_stats_multi_col_basic():
    # table with multiple columns of different types
    table = pa.table(
        {
            "ints": [10, 20, 30],
            "floats": [1.5, 2.5, 3.5],
        }
    )
    result = compute_stats(table)

    assert set(result.keys()) == {"ints", "floats"}

    ints = result["ints"]
    assert ints.min_value == 10
    assert ints.max_value == 30
    assert ints.null_count == 0

    floats = result["floats"]
    assert floats.min_value == 1.5
    assert floats.max_value == 3.5
    assert floats.null_count == 0


def test_compute_stats_null_count_basic():
    # column with some nulls — min_value/max_value should ignore them,
    # null_count reflects them, includes them
    table = pa.table({"a": [1, None, 3, None, 5]})
    result = compute_stats(table)

    stats = result["a"]
    assert stats.min_value == 1
    assert stats.max_value == 5
    assert stats.null_count == 2


def test_compute_stats_empty_table():
    # zero rows, but the column still exists in the schema.
    # pa.array([]) needs an explicit type — nothing to infer from.
    table = pa.table({"a": pa.array([], type=pa.int64())})
    result = compute_stats(table)

    assert set(result.keys()) == {"a"}
    stats = result["a"]
    # min_value_max_value on an empty column returns null -> .as_py() is None
    assert stats.min_value is None
    assert stats.max_value is None
    assert stats.null_count == 0


def test_compute_stats_string_col():
    # lexicographic sort
    table = pa.table({"fruit": ["banana", "apple", "cherry", "blueberry"]})
    result = compute_stats(table)

    stats = result["fruit"]
    assert stats.min_value == "apple"  # "a..." comes first
    assert stats.max_value == "cherry"  # "c..." comes last
    assert stats.null_count == 0
