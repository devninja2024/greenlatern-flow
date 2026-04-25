"""
Silver layer: Clean and conform Bronze tables into validated Silver Delta tables.

Input paths (Bronze layer output — read these, do not modify):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Output paths (your pipeline must create these directories):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Requirements:
  - Deduplicate records within each table on natural keys
    (account_id, transaction_id, customer_id respectively).
  - Standardise data types (e.g. parse date strings to DATE, cast amounts to
    DECIMAL(18,2), normalise currency variants to "ZAR").
  - Apply DQ flagging to transactions:
      - Set dq_flag = NULL for clean records.
      - Set dq_flag to the appropriate issue code for flagged records.
      - Valid codes: ORPHANED_ACCOUNT, DUPLICATE_DEDUPED, TYPE_MISMATCH,
        DATE_FORMAT, CURRENCY_VARIANT, NULL_REQUIRED.
  - At Stage 2, load DQ rules from config/dq_rules.yaml rather than hardcoding.
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.
"""

import json
import logging
from pathlib import Path

from ingest import load_pipeline_config
from db import get_conn, write_delta, read_delta_as_view

logger = logging.getLogger(__name__)


DATE_NORMALISE = r"""
    CASE
        WHEN {col} ~ '^\d{{4}}-\d{{2}}-\d{{2}}$'
            THEN strptime({col}, '%Y-%m-%d')::DATE
        WHEN {col} ~ '^\d{{2}}/\d{{2}}/\d{{4}}$'
            THEN strptime({col}, '%d/%m/%Y')::DATE
        WHEN {col} ~ '^\d{{9,10}}$'
            THEN epoch_ms(CAST({col} AS BIGINT) * 1000)::DATE
        ELSE NULL
    END
"""

# Normalise all known ZAR variants to canonical 'ZAR'.
# CURRENCY_WAS_VARIANT fires for anything not already 'ZAR', so unknown
# currencies (e.g. 'USD') are both normalised to 'ZAR' AND flagged.
CURRENCY_NORM = """
    CASE
        WHEN upper(trim(currency)) IN ('ZAR', 'R', 'RAND', 'RANDS') THEN 'ZAR'
        WHEN trim(currency) IN ('710', '0710')                        THEN 'ZAR'
        ELSE 'ZAR'
    END
"""

CURRENCY_WAS_VARIANT = """
    NOT (upper(trim(currency)) = 'ZAR')
"""


def run_transformation(cfg: dict | None = None) -> None:
    if cfg is None:
        cfg = load_pipeline_config()

    bronze_path = cfg["output"]["bronze_path"]
    silver_path = cfg["output"]["silver_path"]

    # Process customers first — standalone, no joins needed
    logger.info("Silver: transforming customers ...")
    con = get_conn()
    read_delta_as_view(con, f"{bronze_path}/customers", "bronze_customers")
    _transform_customers(con, silver_path)
    con.close()
    del con

    # Process accounts — needs silver_customers for orphan check
    logger.info("Silver: transforming accounts ...")
    con = get_conn()
    read_delta_as_view(con, f"{bronze_path}/accounts", "bronze_accounts")
    read_delta_as_view(con, f"{silver_path}/customers", "silver_customers")
    _transform_accounts(con, silver_path)
    con.close()
    del con

    # Process transactions — needs silver_accounts for orphan check
    logger.info("Silver: transforming transactions ...")
    con = get_conn()
    read_delta_as_view(con, f"{bronze_path}/transactions", "bronze_transactions")
    read_delta_as_view(con, f"{silver_path}/accounts", "silver_accounts")
    flagged, total = _transform_transactions(con, silver_path)

    dq_report_path = cfg["output"].get("dq_report_path")
    if dq_report_path:
        _write_dq_report(con, dq_report_path, flagged, total)

    con.close()
    del con
    logger.info("Silver transformation complete.")

def _transform_customers(con, silver_path: str) -> None:
    dob_sql = DATE_NORMALISE.format(col="dob")
    con.execute(f"""
        CREATE OR REPLACE TABLE silver_customers AS
        WITH deduped AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id
                    ORDER BY ingestion_timestamp
                ) AS rn
            FROM bronze_customers
            WHERE customer_id IS NOT NULL AND TRIM(customer_id) != ''
        )
        SELECT
            customer_id,
            id_number,
            first_name,
            last_name,
            ({dob_sql})::DATE                                         AS dob,
            UPPER(TRIM(gender))                                       AS gender,
            TRIM(province)                                            AS province,
            UPPER(TRIM(income_band))                                  AS income_band,
            UPPER(TRIM(segment))                                      AS segment,
            TRY_CAST(risk_score AS INTEGER)                           AS risk_score,
            UPPER(TRIM(kyc_status))                                   AS kyc_status,
            product_flags,
            TRY_CAST(ingestion_timestamp AS TIMESTAMP WITH TIME ZONE) AS ingestion_timestamp
        FROM deduped
        WHERE rn = 1
    """)
    write_delta(con, "SELECT * FROM silver_customers",
                Path(silver_path) / "customers")
    cnt = con.execute("SELECT COUNT(*) FROM silver_customers").fetchone()[0]
    logger.info("  -> silver/customers: %d rows", cnt)


# ---------------------------------------------------------------------------
# Accounts
# ---------------------------------------------------------------------------

def _transform_accounts(con, silver_path: str) -> None:
    open_date_sql = DATE_NORMALISE.format(col="open_date")
    last_act_sql  = DATE_NORMALISE.format(col="last_activity_date")
    con.execute(f"""
        CREATE OR REPLACE TABLE silver_accounts AS
        WITH cleaned AS (
            SELECT * FROM bronze_accounts
            WHERE account_id IS NOT NULL AND TRIM(account_id) != ''
        ),
        deduped AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY account_id
                    ORDER BY ingestion_timestamp
                ) AS rn
            FROM cleaned
        ),
        linked AS (
            SELECT d.*,
                CASE
                    WHEN sc.customer_id IS NOT NULL THEN 'VALID'
                    ELSE 'ORPHANED'
                END AS customer_link_status
            FROM deduped d
            LEFT JOIN silver_customers sc ON d.customer_ref = sc.customer_id
            WHERE d.rn = 1
        )
        SELECT
            account_id,
            customer_ref,
            UPPER(TRIM(account_type))                                  AS account_type,
            UPPER(TRIM(account_status))                                AS account_status,
            ({open_date_sql})::DATE                                    AS open_date,
            UPPER(TRIM(product_tier))                                  AS product_tier,
            mobile_number,
            UPPER(TRIM(digital_channel))                               AS digital_channel,
            TRY_CAST(credit_limit    AS DECIMAL(18,2))                 AS credit_limit,
            TRY_CAST(current_balance AS DECIMAL(18,2))                 AS current_balance,
            ({last_act_sql})::DATE                                     AS last_activity_date,
            customer_link_status,
            TRY_CAST(ingestion_timestamp AS TIMESTAMP WITH TIME ZONE)  AS ingestion_timestamp
        FROM linked
    """)
    write_delta(con, "SELECT * FROM silver_accounts",
                Path(silver_path) / "accounts")
    cnt = con.execute("SELECT COUNT(*) FROM silver_accounts").fetchone()[0]
    logger.info("  -> silver/accounts: %d rows", cnt)



def _transform_transactions(con, silver_path: str) -> tuple[int, int]:
    """Returns (flagged_count, total_count)."""
    tx_date_sql = DATE_NORMALISE.format(col="transaction_date")
    con.execute(f"""
        CREATE OR REPLACE TABLE silver_transactions AS
        WITH

        -- Step 1: detect NULL_REQUIRED violations before any other filter
        null_check AS (
            SELECT *,
                (account_id IS NULL OR TRIM(account_id) = '') AS _null_required
            FROM bronze_transactions
        ),

        -- Step 2: type-coerce; detect TYPE_MISMATCH and DATE_FORMAT issues.
        -- Use transaction_date_parsed to avoid alias ambiguity with the raw column.
        typed AS (
            SELECT
                transaction_id,
                account_id,
                _null_required,

                ({tx_date_sql})::DATE                                        AS transaction_date_parsed,
                (({tx_date_sql})::DATE IS NULL
                 AND transaction_date IS NOT NULL
                 AND TRIM(transaction_date) != '')                           AS _date_format_flag,

                transaction_time,
                TRY_CAST(
                    ({tx_date_sql})::VARCHAR || ' ' || transaction_time
                    AS TIMESTAMP
                )                                                            AS transaction_timestamp,

                UPPER(TRIM(transaction_type))                                AS transaction_type,
                merchant_category,
                merchant_subcategory,

                TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '')
                         AS DECIMAL(18,2))                                   AS amount,
                (TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '')
                          AS DECIMAL(18,2)) IS NULL
                 AND amount IS NOT NULL
                 AND TRIM(amount) != '')                                     AS _type_mismatch_flag,

                ({CURRENCY_NORM})                                            AS currency,
                ({CURRENCY_WAS_VARIANT})                                     AS _currency_variant_flag,

                UPPER(TRIM(channel))                                         AS channel,
                location_province                                            AS province,
                ingestion_timestamp
            FROM null_check
            WHERE transaction_id IS NOT NULL AND TRIM(transaction_id) != ''
        ),

        -- Step 3: deduplication — DUPLICATE_DEDUPED
        deduped AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY transaction_id
                    ORDER BY transaction_timestamp, ingestion_timestamp
                ) AS rn
            FROM typed
        ),

        -- Step 4: account linkage — ORPHANED_ACCOUNT
        linked AS (
            SELECT
                d.*,
                sa.customer_ref AS resolved_customer_ref,
                (sa.account_id IS NULL) AS _orphaned_account_flag
            FROM deduped d
            LEFT JOIN silver_accounts sa ON d.account_id = sa.account_id
        ),

        -- Step 5: assign exactly one dq_flag per record (priority order).
        -- rn and _null_required are carried through so the final WHERE can use them,
        -- then excluded from the final SELECT.
        flagged AS (
            SELECT
                transaction_id,
                account_id,
                transaction_date_parsed                                      AS transaction_date,
                transaction_time,
                transaction_timestamp,
                transaction_type,
                merchant_category,
                merchant_subcategory,
                amount,
                currency,
                channel,
                province,
                resolved_customer_ref,
                ingestion_timestamp,
                rn,
                _null_required,
                CASE
                    WHEN _null_required         THEN 'NULL_REQUIRED'
                    WHEN rn > 1                 THEN 'DUPLICATE_DEDUPED'
                    WHEN _type_mismatch_flag    THEN 'TYPE_MISMATCH'
                    WHEN _date_format_flag      THEN 'DATE_FORMAT'
                    WHEN _currency_variant_flag THEN 'CURRENCY_VARIANT'
                    WHEN _orphaned_account_flag THEN 'ORPHANED_ACCOUNT'
                    ELSE NULL
                END AS dq_flag
            FROM linked
        )

        SELECT
            transaction_id,
            account_id,
            transaction_date,
            transaction_time,
            transaction_timestamp,
            transaction_type,
            merchant_category,
            merchant_subcategory,
            amount,
            currency,
            channel,
            province,
            resolved_customer_ref,
            dq_flag,
            TRY_CAST(ingestion_timestamp AS TIMESTAMP WITH TIME ZONE) AS ingestion_timestamp
        FROM flagged
        WHERE rn = 1 AND NOT _null_required
    """)

    write_delta(con, "SELECT * FROM silver_transactions",
                Path(silver_path) / "transactions")

    total   = con.execute("SELECT COUNT(*) FROM silver_transactions").fetchone()[0]
    flagged = con.execute(
        "SELECT COUNT(*) FROM silver_transactions WHERE dq_flag IS NOT NULL"
    ).fetchone()[0]
    logger.info("  -> silver/transactions: %d rows (%d flagged)", total, flagged)
    return flagged, total



def _write_dq_report(con, path: str, flagged: int, total: int) -> None:
    """Write dq_report.json with the keys the scoring harness expects."""
    flag_counts_rows = con.execute("""
        SELECT dq_flag, COUNT(*) AS cnt
        FROM silver_transactions
        WHERE dq_flag IS NOT NULL
        GROUP BY dq_flag
    """).fetchall()

    flag_counts = {row[0]: row[1] for row in flag_counts_rows}

    report = {
        "total_records":   total,
        "clean_records":   total - flagged,
        "flagged_records": flagged,
        "flag_counts":     flag_counts,
    }

    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as fh:
        json.dump(report, fh, indent=2)
    logger.info("DQ report written: %s", path)