from mini_snow.storage import PartitionFile
from mini_snow.stats import ColumnStats
from pathlib import Path, PosixPath
import sqlite3
from datetime import date, datetime


sqlite3.register_adapter(Path, str)
sqlite3.register_adapter(PosixPath, str)
sqlite3.register_adapter(date, lambda d: d.isoformat())
sqlite3.register_adapter(datetime, lambda d: d.isoformat())


class Catalog:
    def __init__(self, db_path: Path):
        self.con = sqlite3.connect(db_path)
        self.con.execute("PRAGMA foreign_keys = ON")
        self._create_schema()

    def _create_schema(self):
        self.con.executescript("""
                            CREATE TABLE IF NOT EXISTS files (id INTEGER PRIMARY KEY, parquet_path TEXT NOT NULL UNIQUE,
                            row_count INTEGER NOT NULL,
                            byte_size INTEGER NOT NULL) ;

                            CREATE TABLE IF NOT EXISTS column_stats (file_id INTEGER NOT NULL,                column_name TEXT NOT NULL, 
                            min_value BLOB,
                            max_value BLOB,
                            null_count INTEGER NOT NULL,
                            PRIMARY KEY (file_id, column_name), 
                            FOREIGN KEY (file_id) REFERENCES files(id)
                        ); 
                            """)

        self.con.commit()

    def register_file(
        self, partition_file: PartitionFile, stats: dict[str, ColumnStats]
    ) -> int:
        with self.con:
            cur = self.con.execute(
                "INSERT into files (parquet_path, row_count, byte_size) VALUES (?, ?, ?)",
                (
                    partition_file.parquet_path,
                    partition_file.row_count,
                    partition_file.byte_size,
                ),
            )

            file_id = cur.lastrowid
            row_items = [
                (file_id, col_name, s.min_value, s.max_value, s.null_count)
                for col_name, s in stats.items()
            ]
            self.con.executemany(
                "INSERT INTO column_stats (file_id, column_name, min_value, max_value, null_count) VALUES (?, ?, ?, ?, ?)",
                row_items,
            )
        return file_id
