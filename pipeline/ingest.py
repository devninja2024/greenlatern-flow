"""
Bronze layer: Ingest raw source data into Delta Parquet tables.

Input paths (read-only mounts — do not write here):
  /data/input/accounts.csv
  /data/input/transactions.jsonl
  /data/input/customers.csv

Output paths (your pipeline must create these directories):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Requirements:
  - Preserve source data as-is; do not transform at this layer.
  - Add an `ingestion_timestamp` column (TIMESTAMP) recording when each
    record entered the Bronze layer. Use a consistent timestamp for the
    entire ingestion run (not per-row).
  - Write each table as a Delta Parquet table (not plain Parquet).
  - Read paths from config/pipeline_config.yaml — do not hardcode paths.
  - All paths are absolute inside the container (e.g. /data/input/accounts.csv).
"""
import logging
import os
from pathlib import Path
import yaml
from db import get_conn, now_utc_str, write_delta

logger = logging.getLogger(__name__)

_DEFAULT_CONFIG = Path(__file__).parent.parent / "config" / "pipeline_config.yaml"
_RUNTIME_CONFIG = Path(__file__).parent.parent / "config" / "pipeline_config.yaml"


def load_pipeline_config(config_path: str | None = None) -> dict:
    env_path = os.environ.get("CONFIG_PATH")
    path = Path(config_path) if config_path else Path(env_path) if env_path else None

    if not path or not path.is_file():
        path = _RUNTIME_CONFIG if _RUNTIME_CONFIG.is_file() else _DEFAULT_CONFIG

    with open(path) as fh:
        cfg: dict = yaml.safe_load(fh)

    cfg.setdefault("input", {})
    cfg.setdefault("output", {})

    if input_dir := os.environ.get("INPUT_DIR"):
        base = Path(input_dir)
        cfg["input"]["accounts_path"]     = str(base / "accounts.csv")
        cfg["input"]["customers_path"]    = str(base / "customers.csv")
        cfg["input"]["transactions_path"] = str(base / "transactions.jsonl")

    if output_dir := os.environ.get("OUTPUT_DIR"):
        base = Path(output_dir)
        cfg["output"]["bronze_path"]    = str(base / "bronze")
        cfg["output"]["silver_path"]    = str(base / "silver")
        cfg["output"]["gold_path"]      = str(base / "gold")
        cfg["output"]["dq_report_path"] = str(base / "dq_report.json")

    return cfg


def run_ingestion(cfg: dict | None = None) -> None:
    if cfg is None:
        cfg = load_pipeline_config()

    bronze = cfg["output"]["bronze_path"]
    ts     = now_utc_str()
    con    = get_conn()

    logger.info("Bronze: ingesting accounts ...")
    _ingest_csv(con, cfg["input"]["accounts_path"],
                Path(bronze) / "accounts", ts, "accounts")

    logger.info("Bronze: ingesting customers ...")
    _ingest_csv(con, cfg["input"]["customers_path"],
                Path(bronze) / "customers", ts, "customers")

    logger.info("Bronze: ingesting transactions ...")
    _ingest_jsonl(con, cfg["input"]["transactions_path"],
                  Path(bronze) / "transactions", ts)

    con.close()
    logger.info("Bronze ingestion complete.")


def _ingest_csv(con, source_path: str, dest: Path, ts: str, name: str) -> None:
    safe_path = str(source_path).replace("'", "''")
    safe_ts   = ts.replace("'", "''")

    con.execute(f"""
        CREATE OR REPLACE VIEW bronze_{name}_src AS
        SELECT *, '{safe_ts}' AS ingestion_timestamp
        FROM read_csv_auto(
            '{safe_path}',
            header        = true,
            all_varchar   = true,
            ignore_errors = false
        )
    """)
    write_delta(con, f"SELECT * FROM bronze_{name}_src", dest, mode="overwrite")
    cnt = con.execute(f"SELECT COUNT(*) FROM bronze_{name}_src").fetchone()[0]
    logger.info("  -> %s: %d rows -> %s", name, cnt, dest)


def _ingest_jsonl(con, source_path: str, dest: Path, ts: str) -> None:
    safe_path = str(source_path).replace("'", "''")
    safe_ts   = ts.replace("'", "''")

    probe_cols = {
        r[0] for r in con.execute(f"""
            SELECT column_name FROM (
                DESCRIBE SELECT * FROM read_json(
                    '{safe_path}',
                    format='newline_delimited',
                    maximum_object_size=10000000
                ) LIMIT 0
            )
        """).fetchall()
    }

    subcategory_expr = (
        "CAST(merchant_subcategory AS VARCHAR) AS merchant_subcategory"
        if "merchant_subcategory" in probe_cols
        else "NULL::VARCHAR AS merchant_subcategory"
    )

    con.execute(f"""
        CREATE OR REPLACE VIEW bronze_transactions_src AS
        SELECT
            TRIM('"' FROM CAST(transaction_id       AS VARCHAR)) AS transaction_id,
            TRIM('"' FROM CAST(account_id           AS VARCHAR)) AS account_id,
            TRIM('"' FROM CAST(transaction_date     AS VARCHAR)) AS transaction_date,
            TRIM('"' FROM CAST(transaction_time     AS VARCHAR)) AS transaction_time,
            TRIM('"' FROM CAST(transaction_type     AS VARCHAR)) AS transaction_type,
            TRIM('"' FROM CAST(merchant_category    AS VARCHAR)) AS merchant_category,
            {subcategory_expr},
            TRIM('"' FROM CAST(amount               AS VARCHAR)) AS amount,
            TRIM('"' FROM CAST(currency             AS VARCHAR)) AS currency,
            TRIM('"' FROM CAST(channel              AS VARCHAR)) AS channel,
            TRIM('"' FROM CAST(location.province    AS VARCHAR)) AS location_province,
            TRIM('"' FROM CAST(location.city        AS VARCHAR)) AS location_city,
            TRIM('"' FROM CAST(location.coordinates AS VARCHAR)) AS location_coordinates,
            TRIM('"' FROM CAST(metadata.device_id   AS VARCHAR)) AS metadata_device_id,
            TRIM('"' FROM CAST(metadata.session_id  AS VARCHAR)) AS metadata_session_id,
            TRIM('"' FROM CAST(metadata.retry_flag  AS VARCHAR)) AS metadata_retry_flag,
            '{safe_ts}' AS ingestion_timestamp
        FROM read_json(
            '{safe_path}',
            format='newline_delimited',
            maximum_object_size=10000000
        )
    """)
    write_delta(con, "SELECT * FROM bronze_transactions_src", dest, mode="overwrite")
    cnt = con.execute("SELECT COUNT(*) FROM bronze_transactions_src").fetchone()[0]
    logger.info("  -> transactions: %d rows -> %s", cnt, dest)
