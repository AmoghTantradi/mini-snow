from pathlib import Path
from mini_snow.catalog import Catalog
import pyarrow as pa
import pyarrow.csv as pacsv
from mini_snow.storage import write_partition
from mini_snow.stats import compute_stats


def ingest_csv(
    catalog: Catalog,
    csv_path: Path,
    write_path: Path,
    partition_size: int = 50000,
    delimiter: str = ",",
) -> list[int]:
    """Ingest a CSV into the catalog as N partitioned Parquet files.

    Atomicity: per-partition. Each partition's (write, stats, register) is
    atomic via register_file's internal transaction. If a partition fails
    mid-loop, prior partitions remain registered and their Parquet filest
    remain on disk. The catalog and filesystem may be left in an
    intermediate state; the caller should reset both before retrying.

    Whole-ingest atomicity is deferred to M5 (manifests), which provide
    natural recovery semantics via versioned snapshots.
    """
    file_ids: list[int] = []
    write_path.mkdir(parents=True, exist_ok=True)

    def _flush_partition(raw_partition: pa.Table, idx: int):

        partition_path = write_path / f"{idx:04d}.parquet"
        partition_file = write_partition(raw_partition, partition_path)

        partition_stats = compute_stats(raw_partition)

        file_id = catalog.register_file(partition_file, partition_stats)
        file_ids.append(file_id)

    parse_options = pacsv.ParseOptions(delimiter=delimiter)
    with pacsv.open_csv(csv_path, parse_options=parse_options) as reader:
        current_row_count = 0
        current_rows: list[pa.RecordBatch] = []
        partition_number = 0
        for batch in reader:
            current_rows.append(batch)
            current_row_count += batch.num_rows

            while current_row_count >= partition_size:
                new_table = pa.Table.from_batches(current_rows)
                partition = new_table.slice(0, partition_size)

                _flush_partition(partition, partition_number)

                partition_number += 1
                remainder = new_table.slice(partition_size)

                current_rows = remainder.to_batches()
                current_row_count = remainder.num_rows
        if current_row_count > 0:
            last_partition = pa.Table.from_batches(current_rows)
            _flush_partition(last_partition, partition_number)
        return file_ids
