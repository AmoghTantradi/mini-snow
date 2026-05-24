import pyarrow as pa
import pyarrow.compute as pc
from dataclasses import dataclass

from typing import Any


@dataclass(frozen=True)
class ColumnStats:
    column_name: str
    min_value: Any
    max_value: Any
    null_count: int


def compute_stats(table: pa.Table) -> dict[str, ColumnStats]:
    stats = {}
    for col_name in table.column_names:
        column_data = table[col_name]

        min_max_struct = pc.min_max(column_data)

        stats[col_name] = ColumnStats(
            column_name=col_name,
            min_value=min_max_struct["min"].as_py(),
            max_value=min_max_struct["max"].as_py(),
            null_count=column_data.null_count,
        )

    return stats
