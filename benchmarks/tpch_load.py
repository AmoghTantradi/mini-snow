import time

from pathlib import Path
from mini_snow.catalog import Catalog
from mini_snow.ingest import ingest_csv


PARENT_DIR = Path(__file__).resolve().parent.parent

LINEITEM_PATH = PARENT_DIR / "data" / "tpch" / "lineitem.csv"

CATALOG_PATH = PARENT_DIR / "data" / "catalog.db"


PARTITION_PATH_DIR = PARENT_DIR / "data" / "tpch" / "lineitem"


if CATALOG_PATH.exists():
    CATALOG_PATH.unlink()
if PARTITION_PATH_DIR.exists():
    import shutil

    shutil.rmtree(PARTITION_PATH_DIR)


catalog = Catalog(CATALOG_PATH)


t0 = time.time()

file_ids = ingest_csv(
    catalog, LINEITEM_PATH, PARTITION_PATH_DIR, partition_size=50000, delimiter="|"
)


elapsed = time.time() - t0

print(f"ingested {len(file_ids)} partitions in {elapsed:.1f}s")

print(f"{6_001_215 / elapsed:,.0f} row / sec")

total_rows = catalog.con.execute("SELECT SUM(row_count) FROM files").fetchone()[0]

stat_rows = catalog.con.execute("SELECT COUNT(*) FROM column_stats").fetchone()[0]

print(f"total rows: {total_rows}")

print(f"column stat rows: {stat_rows}")
