import logging
import os
from datetime import datetime, timezone
from pathlib import Path
import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

logger = logging.getLogger(__name__)


def get_conn(memory_limit: str = "2GB", threads: int = 2) -> duckdb.DuckDBPyConnection:
    # spill to tmpfs so ephemeral working files don't pollute /data/output
    spill_dir = Path("/tmp/duckdb_spill")
    spill_dir.mkdir(parents=True, exist_ok=True) 

    limit = os.environ.get("DUCKDB_MEMORY_LIMIT", memory_limit)

    con = duckdb.connect(":memory:")
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET memory_limit = '{limit}'")
    con.execute(f"SET temp_directory = '{spill_dir}'")
    return con


def now_utc_str() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def write_delta(
    con: duckdb.DuckDBPyConnection,
    query: str,
    path: Path | str,
    mode: str = "overwrite",
) -> None:
    path = Path(path)
    path.mkdir(parents=True, exist_ok=True)
    tbl = con.sql(query).arrow()

    # preserve DATE columns as date32 — DuckDB returns date32 from ::DATE casts
    # and some Delta writers silently widen to string if not enforced here
    fields, cols = [], []
    for i, field in enumerate(tbl.schema):
        col = tbl.column(i)
        if pa.types.is_date(field.type) and field.type != pa.date32():
            col = col.cast(pa.date32())
            field = field.with_type(pa.date32())
        fields.append(field)
        cols.append(col)

    tbl = pa.table(
        {f.name: c for f, c in zip(fields, cols)},
        schema=pa.schema(fields),
    )
    write_deltalake(str(path), tbl, mode=mode)


def read_delta_as_view(
    con: duckdb.DuckDBPyConnection,
    path: str | Path,
    view_name: str,
) -> int:
    if not _is_safe_identifier(view_name):
        raise ValueError(f"unsafe view name: {view_name!r}")
    dataset = DeltaTable(str(Path(path))).to_pyarrow_dataset()
    con.register(view_name, dataset)
    count = con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0]
    logger.info("  %s: %s rows", view_name, f"{count:,}")
    return count


def delta_exists(path: str | Path) -> bool:
    p = Path(path)
    return p.is_dir() and (p / "_delta_log").is_dir()


def _is_safe_identifier(name: str) -> bool:
    return name.isidentifier() and not name.startswith("_")
