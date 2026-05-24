import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from dataclasses import dataclass


@dataclass(frozen=True)
class PartitionFile:
    parquet_path: Path
    row_count: int
    byte_size: int


def write_partition(table: pa.Table, dest_path: Path) -> PartitionFile:

    num_rows = table.num_rows

    pq.write_table(table, dest_path)

    file_size_bytes = dest_path.stat().st_size

    return PartitionFile(dest_path, num_rows, file_size_bytes)
