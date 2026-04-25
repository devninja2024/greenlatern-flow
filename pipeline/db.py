import logging
import os
from datetime import datetime, timezone
from pathlib import Path
import duckdb
from deltalake import DeltaTable, write_deltalake
import pyarrow as pa

logger = logging.getLogger(__name__)


def get_conn(memory_limit: str = "1GB", threads: int = 1) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute("SET temp_directory = '/tmp/duckdb_spill'")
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
    reader = con.sql(query).fetch_arrow_reader(batch_size=50_000)
    write_deltalake(str(path), reader, mode=mode)


def read_delta_as_view(
    con: duckdb.DuckDBPyConnection,
    path: str | Path,
    view_name: str,
) -> int:
    if not _is_safe_identifier(view_name):
        raise ValueError(f"Unsafe view name: {view_name!r}")
    dataset = DeltaTable(str(Path(path))).to_pyarrow_dataset()
    con.register(view_name, dataset)
    row_count = con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0]
    logger.info(f"  {view_name}: {row_count:,} rows")
    return row_count


def delta_exists(path: str | Path) -> bool:
    path = Path(path)
    delta_log = path / "_delta_log"
    return path.is_dir() and delta_log.is_dir()


def _is_safe_identifier(name: str) -> bool:
    """Allow only alphanumeric characters and underscores in SQL identifiers."""
    return name.isidentifier() and not name.startswith("_")