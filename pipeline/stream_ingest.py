"""
Stage 3 — Streaming extension: Process micro-batch JSONL files from /data/stream/.

This module is only used at Stage 3. You do not need to implement it for
Stage 1 or Stage 2.

Input paths:
  /data/stream/            — Directory of micro-batch JSONL files, arriving
                             during pipeline execution. The scoring system
                             drops new files here while your container runs.

Output paths (your pipeline must create these directories):
  /data/output/stream_gold/current_balances/    — 4 fields; upsert table
  /data/output/stream_gold/recent_transactions/ — 7 fields; last 50 per account

Requirements:
  - Poll /data/stream/ periodically for new files (the scoring system will
    deliver micro-batches over the course of the run).
  - Process each new file and merge results into the stream_gold tables.
  - current_balances: maintain one row per account_id (upsert/merge).
  - recent_transactions: maintain the 50 most recent transactions per account.
  - SLA: updated_at must be within 300 seconds of the source event timestamp
    for full credit; 300–600 seconds receives partial credit.
  - Write all stream_gold output as Delta Parquet tables.
  - The stream_ingest loop must terminate on its own when no new files have
    arrived for a reasonable quiesce period. The container has a 30-minute
    hard timeout — do not run indefinitely.

See output_schema_spec.md §5 and §6 for the full field-by-field specification
of current_balances and recent_transactions.

See docker_interface_contract.md §3 for the /data/stream/ mount details.
"""

import logging
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from db import get_conn
from ingest import load_pipeline_config

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECS    = 10
QUIESCE_TIMEOUT_SECS  = 60
MAX_RECENT_PER_ACCOUNT = 50

PROCESSED_FILES_LOG = Path(tempfile.gettempdir()) / "stream_processed_files.txt"

_DQ_RULES_PATHS = [
    Path("/data/config/dq_rules.yaml"),
    Path("/app/config/dq_rules.yaml"),
]


def _read_balance_types() -> tuple[frozenset[str], frozenset[str]]:
    """Split the transaction_type domain from dq_rules into credit/debit sets.

    Reads the first dq_rules.yaml it finds. Falls back to hardcoded values if
    neither config path exists (e.g. in local unit tests).
    """
    for p in _DQ_RULES_PATHS:
        if not p.is_file():
            continue
        rules = yaml.safe_load(p.read_text())
        allowed = [
            t.upper()
            for t in rules.get("domain_checks", {})
                         .get("transaction_type", {})
                         .get("allowed", [])
        ]
        credits = frozenset(t for t in allowed if t in {"CREDIT", "REVERSAL"})
        debits  = frozenset(t for t in allowed if t in {"DEBIT", "FEE"})
        return credits, debits

    logger.warning("dq_rules.yaml not found, falling back to hardcoded balance types")
    return frozenset({"CREDIT", "REVERSAL"}), frozenset({"DEBIT", "FEE"})


def _load_processed_files() -> set:
    if PROCESSED_FILES_LOG.exists():
        return set(PROCESSED_FILES_LOG.read_text().splitlines())
    return set()


def _mark_processed(filename: str) -> None:
    with open(PROCESSED_FILES_LOG, "a") as f:
        f.write(filename + "\n")


def _now_utc_str() -> str:
    return datetime.now(tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f')


def _parse_jsonl_file(path: Path) -> pa.Table:
    con = get_conn(memory_limit="2GB")
    safe_path = str(path).replace("'", "''")

    # check whether the file has a channel column before building the SELECT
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

    channel_expr = (
        "CAST(channel AS VARCHAR) AS channel"
        if "channel" in probe_cols
        else "NULL::VARCHAR AS channel"
    )

    date_norm = r"""
        CASE
            WHEN TRIM('"' FROM CAST(transaction_date AS VARCHAR)) ~ '^\d{4}-\d{2}-\d{2}$'
                THEN strptime(TRIM('"' FROM CAST(transaction_date AS VARCHAR)), '%Y-%m-%d')::DATE
            WHEN TRIM('"' FROM CAST(transaction_date AS VARCHAR)) ~ '^\d{2}/\d{2}/\d{4}$'
                THEN strptime(TRIM('"' FROM CAST(transaction_date AS VARCHAR)), '%d/%m/%Y')::DATE
            WHEN TRIM('"' FROM CAST(transaction_date AS VARCHAR)) ~ '^\d{9,10}$'
                THEN epoch_ms(CAST(TRIM('"' FROM CAST(transaction_date AS VARCHAR)) AS BIGINT) * 1000)::DATE
            ELSE NULL
        END
    """

    try:
        result = con.execute(f"""
            SELECT
                TRIM('"' FROM CAST(transaction_id   AS VARCHAR)) AS transaction_id,
                TRIM('"' FROM CAST(account_id       AS VARCHAR)) AS account_id,
                TRY_CAST(
                    ({date_norm})::VARCHAR
                    || ' ' ||
                    TRIM('"' FROM CAST(transaction_time AS VARCHAR))
                    AS TIMESTAMP
                )                                                AS transaction_timestamp,
                TRIM('"' FROM CAST(amount           AS VARCHAR)) AS amount,
                UPPER(TRIM(CAST(transaction_type    AS VARCHAR))) AS transaction_type,
                {channel_expr},
                UPPER(TRIM(CAST(currency            AS VARCHAR))) AS currency
            FROM read_json(
                '{safe_path}',
                format='newline_delimited',
                maximum_object_size=10000000
            )
            WHERE transaction_id IS NOT NULL
        """).arrow()
    finally:
        con.close()

    return result


def _upsert_current_balances(
    new_data: pa.Table,
    output_path: Path,
    batch_gold_path: Path | None = None,
) -> None:
    output_path.mkdir(parents=True, exist_ok=True)
    updated_at = _now_utc_str()

    credit_types, debit_types = _read_balance_types()
    credit_sql = ", ".join(f"'{t}'" for t in sorted(credit_types))
    debit_sql  = ", ".join(f"'{t}'" for t in sorted(debit_types))

    con = get_conn(memory_limit="2GB")
    con.register("new_batch", new_data)

    new_balances = con.execute(f"""
        SELECT
            account_id,
            SUM(
                CASE
                    WHEN transaction_type IN ({credit_sql})
                        THEN TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '') AS DECIMAL(18,2))
                    WHEN transaction_type IN ({debit_sql})
                        THEN -TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '') AS DECIMAL(18,2))
                    ELSE 0.0
                END
            )                        AS balance_delta,
            MAX(transaction_timestamp) AS last_transaction_timestamp,
            CAST('{updated_at}' AS TIMESTAMP) AS updated_at
        FROM new_batch
        WHERE account_id IS NOT NULL
          AND transaction_timestamp IS NOT NULL
        GROUP BY account_id
    """).arrow()
    con.close()

    try:
        existing = DeltaTable(str(output_path)).to_pyarrow_dataset().to_table()

        merge_con = get_conn(memory_limit="2GB")
        merge_con.register("existing", existing)
        merge_con.register("incoming", new_balances)

        merged = merge_con.execute("""
            SELECT
                COALESCE(i.account_id, e.account_id) AS account_id,
                CAST(
                    COALESCE(e.current_balance, 0.0) + COALESCE(i.balance_delta, 0.0)
                    AS DECIMAL(18,2)
                ) AS current_balance,
                CASE
                    WHEN i.last_transaction_timestamp IS NOT NULL
                         AND (e.last_transaction_timestamp IS NULL
                              OR i.last_transaction_timestamp > e.last_transaction_timestamp)
                    THEN i.last_transaction_timestamp
                    ELSE e.last_transaction_timestamp
                END AS last_transaction_timestamp,
                COALESCE(i.updated_at, e.updated_at) AS updated_at
            FROM incoming i
            FULL OUTER JOIN existing e ON i.account_id = e.account_id
        """).arrow()
        merge_con.close()

        write_deltalake(str(output_path), merged, mode="overwrite")

    except TableNotFoundError:
        seed_con = get_conn(memory_limit="2GB")
        seed_con.register("incoming", new_balances)

        batch_seed_expr = "0.0"
        if batch_gold_path and (batch_gold_path / "_delta_log").is_dir():
            try:
                batch_tbl = DeltaTable(str(batch_gold_path)).to_pyarrow_dataset().to_table()
                seed_con.register("batch_accounts", batch_tbl)
                batch_seed_expr = """
                    COALESCE(
                        (SELECT TRY_CAST(ba.current_balance AS DECIMAL(18,2))
                         FROM batch_accounts ba
                         WHERE ba.account_id = i.account_id
                         LIMIT 1),
                        0.0
                    )
                """
            except Exception as e:
                logger.warning("couldn't load batch gold for balance seeding: %s", e)

        initial = seed_con.execute(f"""
            SELECT
                account_id,
                CAST(
                    ({batch_seed_expr}) + COALESCE(balance_delta, 0.0)
                    AS DECIMAL(18,2)
                ) AS current_balance,
                last_transaction_timestamp,
                updated_at
            FROM incoming i
        """).arrow()
        seed_con.close()

        write_deltalake(str(output_path), initial, mode="overwrite")

    logger.info("current_balances: upserted %d accounts", new_balances.num_rows)


def _upsert_recent_transactions(new_data: pa.Table, output_path: Path) -> None:
    output_path.mkdir(parents=True, exist_ok=True)
    updated_at = _now_utc_str()

    con = get_conn(memory_limit="2GB")
    con.register("new_batch", new_data)

    new_rows = con.execute(f"""
        SELECT
            account_id,
            transaction_id,
            CAST(transaction_timestamp AS TIMESTAMP) AS transaction_timestamp,
            CAST(
                TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '') AS DECIMAL(18,2))
                AS DECIMAL(18,2)
            ) AS amount,
            transaction_type,
            channel,
            CAST('{updated_at}' AS TIMESTAMP) AS updated_at
        FROM new_batch
        WHERE transaction_id IS NOT NULL
          AND account_id IS NOT NULL
          AND transaction_timestamp IS NOT NULL
    """).arrow()
    con.close()

    try:
        existing = DeltaTable(str(output_path)).to_pyarrow_dataset().to_table()

        merge_con = get_conn(memory_limit="2GB")
        merge_con.register("existing", existing)
        merge_con.register("incoming", new_rows)

        result = merge_con.execute(f"""
            WITH combined AS (
                SELECT * FROM existing
                UNION ALL
                SELECT * FROM incoming
            ),
            deduped AS (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY account_id, transaction_id
                        ORDER BY updated_at DESC
                    ) AS rn
                FROM combined
            ),
            ranked AS (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY account_id
                        ORDER BY transaction_timestamp DESC
                    ) AS recent_rank
                FROM deduped WHERE rn = 1
            )
            SELECT
                account_id, transaction_id, transaction_timestamp,
                amount, transaction_type, channel, updated_at
            FROM ranked
            WHERE recent_rank <= {MAX_RECENT_PER_ACCOUNT}
        """).arrow()
        merge_con.close()

        write_deltalake(str(output_path), result, mode="overwrite")
        row_count = result.num_rows

    except TableNotFoundError:
        write_deltalake(str(output_path), new_rows, mode="overwrite")
        row_count = new_rows.num_rows

    logger.info("recent_transactions: %d rows after merge", row_count)


def run_stream_ingestion(cfg: dict | None = None) -> None:
    if cfg is None:
        cfg = load_pipeline_config()

    streaming_cfg = cfg.get("streaming", {})
    stream_dir      = Path(streaming_cfg.get("stream_input_path",  "data/stream"))
    stream_gold_dir = Path(streaming_cfg.get("stream_gold_path",   "data/output/stream_gold"))

    balances_path    = stream_gold_dir / "current_balances"
    recent_txn_path  = stream_gold_dir / "recent_transactions"
    batch_gold_accts = Path(cfg["output"].get("gold_path", "data/output/gold")) / "dim_accounts"

    poll_interval   = int(streaming_cfg.get("poll_interval_seconds",  POLL_INTERVAL_SECS))
    quiesce_timeout = int(streaming_cfg.get("quiesce_timeout_seconds", QUIESCE_TIMEOUT_SECS))

    if not stream_dir.exists():
        logger.info("stream dir %s not found, skipping", stream_dir)
        return

    logger.info("watching %s for stream files", stream_dir)

    processed = _load_processed_files()
    last_new_file = time.time()

    while True:
        pending = sorted(f for f in stream_dir.glob("*.jsonl") if f.name not in processed)

        if pending:
            last_new_file = time.time()
            for f in pending:
                logger.info("processing %s", f.name)
                try:
                    batch = _parse_jsonl_file(f)
                    if batch.num_rows > 0:
                        _upsert_current_balances(batch, balances_path, batch_gold_accts)
                        _upsert_recent_transactions(batch, recent_txn_path)
                except Exception as exc:
                    logger.error("failed on %s: %s", f.name, exc, exc_info=True)
                finally:
                    _mark_processed(f.name)
                    processed.add(f.name)
        else:
            if time.time() - last_new_file >= quiesce_timeout:
                logger.info("quiesce timeout, stream ingestion done")
                break

        time.sleep(poll_interval)
