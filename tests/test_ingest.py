from mini_snow.ingest import ingest_csv 
from mini_snow.catalog import Catalog
import pyarrow.parquet as pq


def test_ingest_csv_single_partition(tmp_path):
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("id,name\n1,alice\n2,bob\n3,carol\n4,dave\n5,eve\n")
    cat = Catalog(tmp_path / "catalog.db") 
    file_ids = ingest_csv(cat, csv_path, tmp_path / "parts", partition_size=5)

    assert len(file_ids) == 1

    rows = cat.con.execute(
        "SELECT row_count FROM files WHERE id = ?", (file_ids[0], )
    ).fetchone() 

    assert rows == (5,)

def test_ingest_csv_multiple_partitions_even(tmp_path):
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("id\n" + "\n".join(str(i) for i in range(10)) + "\n")
    cat = Catalog(tmp_path / "catalog.db")
    file_ids = ingest_csv(cat, csv_path, tmp_path / "parts", partition_size=5) 

    assert len(file_ids) == 2

    row_counts = [
        cat.con.execute(
            "SELECT row_count FROM files WHERE id = ?", 
            (fid,) 
        ).fetchone()[0] 
        for fid in file_ids
    ]

    assert row_counts == [5, 5]


def test_ingest_csv_uneven_final_partition(tmp_path):
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("id,name\n1,a\n2,b\n3,c\n4,d\n5,e\n")

    cat = Catalog(tmp_path / "catalog.db") 

    file_ids = ingest_csv(cat, csv_path, tmp_path / "parts", partition_size=2)

    assert len(file_ids) == 3 

    row_counts = [
        cat.con.execute(
            "SELECT row_count FROM files where id = ?", (fid, ) 
        ).fetchone()[0] for fid in file_ids
    ]

    assert row_counts == [2, 2, 1]


def test_ingest_csv_registers_stats_per_column(tmp_path):
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("id,name\n1,alice\n2,bob\n3,carol\n")

    cat = Catalog(tmp_path / "catalog.db") 
    file_ids = ingest_csv(cat, csv_path, tmp_path / "parts", partition_size=10) 

    assert len(file_ids) == 1

    fid = file_ids[0]

    cols = cat.con.execute(
        "SELECT column_name FROM column_stats WHERE file_id = ? ORDER BY column_name", (fid,)
    ).fetchall()

    assert [r[0] for r in cols] == ["id", "name"] 

def test_ingest_csv_writes_parquet_files(tmp_path):
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("id\n1\n2\n3\n4\n5\n")
    parts_dir = tmp_path / "parts"

    cat = Catalog(tmp_path / "catalog.db") 

    file_ids = ingest_csv(cat, csv_path, parts_dir, partition_size=2)

    parquet_files = sorted(parts_dir.glob("*.parquet"))

    assert len(parquet_files)  == 3

    assert [p.name for p in parquet_files]  == [
        "0000.parquet",
        "0001.parquet",
        "0002.parquet",
    ]


def test_ingest_csv_parquet_row_counts_match_catalog(tmp_path):
    csv_path = tmp_path / "input.csv"

    csv_path.write_text("id\n" + "\n".join(str(i) for i in range(7)) + "\n")

    parts_dir = tmp_path / "parts"

    cat = Catalog(tmp_path / "catalog.db") 

    file_ids = ingest_csv(cat, csv_path, parts_dir, partition_size = 3)

    assert len(file_ids) == 3

    for fid in file_ids:
        path, expected_rows = cat.con.execute(
            "SELECT parquet_path, row_count FROM files WHERE id = ?", (fid, ) 
        ).fetchone()
        actual_rows = pq.read_metadata(path).num_rows

        assert actual_rows == expected_rows
    

