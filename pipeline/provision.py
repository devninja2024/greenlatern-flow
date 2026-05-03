"""
Gold layer: Join and aggregate Silver tables into the scored output schema.

Input paths (Silver layer output — read these, do not modify):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Output paths (your pipeline must create these directories):
  /data/output/gold/fact_transactions/     — 15 fields (see output_schema_spec.md §2)
  /data/output/gold/dim_accounts/          — 11 fields (see output_schema_spec.md §3)
  /data/output/gold/dim_customers/         — 9 fields  (see output_schema_spec.md §4)

Requirements:
  - Generate surrogate keys (_sk fields) that are unique, non-null, and stable
    across pipeline re-runs on the same input data. Use row_number() with a
    stable ORDER BY on the natural key, or sha2(natural_key, 256) cast to BIGINT.
  - Resolve all foreign key relationships:
      fact_transactions.account_sk  → dim_accounts.account_sk
      fact_transactions.customer_sk → dim_customers.customer_sk
      dim_accounts.customer_id      → dim_customers.customer_id
  - Rename accounts.customer_ref → dim_accounts.customer_id at this layer.
  - Derive dim_customers.age_band from dob (do not copy dob directly).
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.
  - At Stage 2, also write /data/output/dq_report.json summarising DQ outcomes.

See output_schema_spec.md for the complete field-by-field specification.
"""

import logging
from pathlib import Path
from db import get_conn, write_delta, read_delta_as_view
from ingest import load_pipeline_config

logger = logging.getLogger(__name__)


def run_provisioning(cfg: dict | None = None) -> dict[str, int]:
    if cfg is None:
        cfg = load_pipeline_config()

    silver = cfg["output"]["silver_path"]
    gold   = cfg["output"]["gold_path"]
    counts: dict[str, int] = {}

    logger.info("Gold: building dim_customers ...")
    con = get_conn()
    read_delta_as_view(con, f"{silver}/customers", "silver_customers")
    counts["dim_customers"] = _build_dim_customers(con, gold)
    con.close()

    logger.info("Gold: building dim_accounts ...")
    con = get_conn()
    read_delta_as_view(con, f"{silver}/accounts",      "silver_accounts")
    read_delta_as_view(con, f"{gold}/dim_customers",   "gold_dim_customers")
    counts["dim_accounts"] = _build_dim_accounts(con, gold)
    con.close()

    logger.info("Gold: building fact_transactions ...")
    counts["fact_transactions"] = _build_fact_transactions(silver, gold)

    logger.info("Gold provisioning complete.")
    return counts


def _build_dim_customers(con, gold_path: str) -> int:
    con.execute("""
        CREATE OR REPLACE VIEW gold_dim_customers AS
        SELECT
            hash(customer_id) % 9223372036854775807 AS customer_sk,
            customer_id,
            gender,
            province,
            income_band,
            segment,
            CAST(risk_score AS INTEGER) AS risk_score,
            kyc_status,
            CASE
                WHEN FLOOR(DATEDIFF('day', dob, CURRENT_DATE) / 365.25) >= 65 THEN '65+'
                WHEN FLOOR(DATEDIFF('day', dob, CURRENT_DATE) / 365.25) >= 56 THEN '56-65'
                WHEN FLOOR(DATEDIFF('day', dob, CURRENT_DATE) / 365.25) >= 46 THEN '46-55'
                WHEN FLOOR(DATEDIFF('day', dob, CURRENT_DATE) / 365.25) >= 36 THEN '36-45'
                WHEN FLOOR(DATEDIFF('day', dob, CURRENT_DATE) / 365.25) >= 26 THEN '26-35'
                WHEN FLOOR(DATEDIFF('day', dob, CURRENT_DATE) / 365.25) >= 18 THEN '18-25'
                ELSE NULL
            END AS age_band
        FROM silver_customers
        WHERE customer_id IS NOT NULL
    """)
    write_delta(con, "SELECT * FROM gold_dim_customers", Path(gold_path) / "dim_customers")
    cnt = con.execute("SELECT COUNT(*) FROM gold_dim_customers").fetchone()[0]
    logger.info("  -> gold/dim_customers: %d rows", cnt)
    return cnt


def _build_dim_accounts(con, gold_path: str) -> int:
    total = con.execute(
        "SELECT COUNT(*) FROM silver_accounts WHERE account_id IS NOT NULL"
    ).fetchone()[0]

    con.execute("""
        CREATE OR REPLACE VIEW gold_dim_accounts AS
        SELECT
            hash(sa.account_id) % 9223372036854775807 AS account_sk,
            sa.account_id,
            sa.customer_ref       AS customer_id,
            sa.account_type,
            sa.account_status,
            sa.open_date,
            sa.product_tier,
            sa.digital_channel,
            sa.credit_limit,
            sa.current_balance,
            sa.last_activity_date
        FROM silver_accounts sa
        INNER JOIN gold_dim_customers dc ON sa.customer_ref = dc.customer_id
        WHERE sa.account_id IS NOT NULL
    """)
    write_delta(con, "SELECT * FROM gold_dim_accounts", Path(gold_path) / "dim_accounts")
    cnt = con.execute("SELECT COUNT(*) FROM gold_dim_accounts").fetchone()[0]

    if dropped := total - cnt:
        logger.warning(
            "  dim_accounts: %d silver rows dropped (customer_ref not in dim_customers)", dropped
        )
    logger.info("  -> gold/dim_accounts: %d rows", cnt)
    return cnt


def _build_fact_transactions(silver_path: str, gold_path: str) -> int:
    # dim tables are small — load them fully into a fresh connection first,
    # then stream silver_transactions through the join without holding all
    # three PyArrow datasets open simultaneously
    con = get_conn()

    # pull dim tables in as real in-memory tables (they're tiny)
    read_delta_as_view(con, f"{gold_path}/dim_accounts",  "gold_dim_accounts")
    read_delta_as_view(con, f"{gold_path}/dim_customers", "gold_dim_customers")
    con.execute("CREATE TABLE dim_accounts_mem  AS SELECT * FROM gold_dim_accounts")
    con.execute("CREATE TABLE dim_customers_mem AS SELECT * FROM gold_dim_customers")
    con.unregister("gold_dim_accounts")
    con.unregister("gold_dim_customers")

    # now register the big table — only dataset open at this point
    read_delta_as_view(con, f"{silver_path}/transactions", "silver_transactions")

    orphaned = con.execute(
        "SELECT COUNT(*) FROM silver_transactions WHERE dq_flag = 'ORPHANED_ACCOUNT'"
    ).fetchone()[0]
    if orphaned:
        logger.info("  fact_transactions: excluding %d ORPHANED_ACCOUNT rows", orphaned)

    # materialise into a table so DuckDB can spill the join rather than
    # trying to hold the full result in one contiguous allocation
    con.execute("""
        CREATE OR REPLACE TABLE fact_transactions_mat AS
        SELECT
            hash(st.transaction_id) % 9223372036854775807 AS transaction_sk,
            st.transaction_id,
            da.account_sk,
            dc.customer_sk,
            st.transaction_date,
            st.transaction_timestamp,
            st.transaction_type,
            st.merchant_category,
            st.merchant_subcategory,
            st.amount,
            st.currency,
            st.channel,
            dc.province,
            st.dq_flag,
            st.ingestion_timestamp
        FROM silver_transactions st
        INNER JOIN dim_accounts_mem  da ON st.account_id  = da.account_id
        INNER JOIN dim_customers_mem dc ON da.customer_id = dc.customer_id
        WHERE st.transaction_id      IS NOT NULL
          AND st.amount              IS NOT NULL
          AND st.transaction_type    IS NOT NULL
          AND st.transaction_date    IS NOT NULL
          AND st.ingestion_timestamp IS NOT NULL
          AND (st.dq_flag IS NULL OR st.dq_flag != 'ORPHANED_ACCOUNT')
    """)
    con.unregister("silver_transactions")

    write_delta(con, "SELECT * FROM fact_transactions_mat", Path(gold_path) / "fact_transactions")
    cnt = con.execute("SELECT COUNT(*) FROM fact_transactions_mat").fetchone()[0]
    con.close()
    logger.info("  -> gold/fact_transactions: %d rows", cnt)
    return cnt