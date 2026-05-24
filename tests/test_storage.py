import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path

from mini_snow.storage import write_partition, PartitionFile

# pytest ships with a fixture called tmp_path that can be declared as a param for a test
# Pytest sees that parameter name and injects a pathlib.Path pointing to a fresh, empty directory unique to that test. The directory is cleaned up automatically after the test runs. This is the idiomatic way to test code that touches the filesystem.


def test_write_partition_basic(tmp_path: Path):
    # Single int column, verify all fields of the returned PartitionFile.
    table = pa.table({"a": [1, 2, 3, 4, 5]})
    dest = tmp_path / "part_0.parquet"

    result = write_partition(table, dest)

    assert isinstance(result, PartitionFile)
    assert result.parquet_path == dest
    assert result.row_count == 5
    assert result.byte_size > 0
    assert dest.exists()


def test_write_partition_roundtrip(tmp_path: Path):
    # The data must survive a round trip — this is what storage code is FOR.
    # If this fails, every other test is moot.
    original = pa.table(
        {
            "ints": [10, 20, 30],
            "floats": [1.5, 2.5, 3.5],
            "strings": ["a", "b", "c"],
        }
    )
    dest = tmp_path / "part_0.parquet"

    write_partition(original, dest)

    loaded = pq.read_table(dest)
    assert loaded.equals(original)


def test_write_partition_empty_table(tmp_path: Path):
    # Zero rows but a real schema. The file should still be created and
    # readable. Parquet writes a footer with metadata even for empty tables,
    # so byte_size will be > 0.
    table = pa.table({"a": pa.array([], type=pa.int64())})
    dest = tmp_path / "empty.parquet"

    result = write_partition(table, dest)

    assert result.row_count == 0
    assert result.byte_size > 0
    assert dest.exists()

    loaded = pq.read_table(dest)
    assert loaded.num_rows == 0
    assert loaded.column_names == ["a"]


def test_write_partition_byte_size_matches_disk(tmp_path: Path):
    # The byte_size field should equal the actual file size on disk.
    # Cheap check, but it locks the contract in place.
    table = pa.table({"a": list(range(1000))})
    dest = tmp_path / "part.parquet"

    result = write_partition(table, dest)

    assert result.byte_size == dest.stat().st_size
