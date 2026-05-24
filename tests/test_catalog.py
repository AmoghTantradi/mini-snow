import pytest
import sqlite3
from mini_snow.catalog import Catalog
from mini_snow.storage import PartitionFile
from mini_snow.stats import ColumnStats
from pathlib import Path, PosixPath


sqlite3.register_adapter(Path, str) 
sqlite3.register_adapter(PosixPath, str) 


def test_catalog_creates_schema(tmp_path):
    cat = Catalog(tmp_path / "catalog.db")
    rows = cat.con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER by name"
    ).fetchall()
    assert [r[0] for r in rows] == ["column_stats", "files"]


def test_foreign_key_enforced(tmp_path):
    # Should raise integrity error because we're not foreign-keying this to a file_id
    cat = Catalog(tmp_path / "test.db")
    with pytest.raises(sqlite3.IntegrityError):
        cat.con.execute(
            "INSERT INTO column_stats VALUES (?, ?, ?, ?, ?)",
            (999, "x", None, None, 0),
        )
        cat.con.commit()


def test_register_file_round_trip(tmp_path):
    cat = Catalog(tmp_path / "test.db") 
    pf = PartitionFile(
        parquet_path = tmp_path / "part-0001.parquet",
        row_count=1000, 
        byte_size=50000
    )
    stats = {
        "id": ColumnStats(
            column_name="id", 
            min_value=1, 
            max_value=1000, 
            null_count=0
        ),
        "name" : ColumnStats(
            column_name="name", 
            min_value="alice", 
            max_value="zoe", 
            null_count=5
        )
    }

    file_id = cat.register_file(pf, stats) 

    row = cat.con.execute(
        "SELECT id, parquet_path, row_count, byte_size FROM files WHERE id = ?", 
        (file_id, ) 
    ).fetchone()
    assert row == (file_id, str(pf.parquet_path), 1000, 50000) 

    rows = cat.con.execute(
        "SELECT column_name, min_value, max_value, null_count FROM column_stats WHERE file_id = ? ORDER BY column_name",
        (file_id, ) 
    ).fetchall()
    assert rows == [
        ("id", 1, 1000, 0),
        ("name", "alice", "zoe", 5), 
    ]


def test_register_duplicate_path_raises(tmp_path):
    cat = Catalog(tmp_path / "test.db") 
    pf = PartitionFile(
        parquet_path=tmp_path / "part.parquet", 
        row_count = 10,
        byte_size=100, 
    )

    stats = {
        "id" : ColumnStats(column_name="id", min_value=1, max_value=10, null_count=0) 
    }

    cat.register_file(pf, stats) 
    with pytest.raises(sqlite3.IntegrityError):
        cat.register_file(pf, stats) 

    # ensures the unique constraint for the files table ddl is enforced 

def test_register_file_atomic_on_failure(tmp_path):
    cat = Catalog(tmp_path / "test.db")
    pf = PartitionFile(
        parquet_path=tmp_path / "part.parquet", 
        row_count=10, 
        byte_size=100
    )
    bad_stats = {
        "id": ColumnStats(
            column_name="id", 
            min_value=object(),
            max_value=object(),
            null_count=0
        )
    }

    with pytest.raises((sqlite3.InterfaceError, sqlite3.ProgrammingError)):
        cat.register_file(pf, bad_stats) 
    
    rows = cat.con.execute("SELECT * FROM files").fetchall()    

    assert rows == []