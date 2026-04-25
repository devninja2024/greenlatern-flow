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
from datetime import date
from pathlib import Path
from ingest import load_pipeline_config
from db import get_conn, write_delta, read_delta_as_view

logger = logging.getLogger(__name__)

# Max signed Int64 value — used to keep hash-based surrogate keys in range
_INT64_MAX = 9223372036854775807


def run_provisioning(cfg: dict | None = None) -> None:
    if cfg is None:
        cfg = load_pipeline_config()

    silver_path = cfg["output"]["silver_path"]
    gold_path   = cfg["output"]["gold_path"]

    # dim_customers — only needs silver_customers
    logger.info("Gold: building dim_customers ...")
    con = get_conn()
    cnt = read_delta_as_view(con, f"{silver_path}/customers", "silver_customers")
    logger.info("  silver_customers: %d rows", cnt)
    _build_dim_customers(con, gold_path)
    con.close()
    del con

    # dim_accounts — needs silver_accounts + gold_dim_customers
    logger.info("Gold: building dim_accounts ...")
    con = get_conn()
    cnt = read_delta_as_view(con, f"{silver_path}/accounts", "silver_accounts")
    logger.info("  silver_accounts: %d rows", cnt)
    cnt = read_delta_as_view(con, f"{gold_path}/dim_customers", "gold_dim_customers")
    logger.info("  gold_dim_customers: %d rows", cnt)
    _build_dim_accounts(con, gold_path)
    con.close()
    del con

    # fact_transactions — needs silver_transactions + both dim tables
    logger.info("Gold: building fact_transactions ...")
    con = get_conn()
    cnt = read_delta_as_view(con, f"{silver_path}/transactions", "silver_transactions")
    logger.info("  silver_transactions: %d rows", cnt)
    cnt = read_delta_as_view(con, f"{gold_path}/dim_accounts", "gold_dim_accounts")
    logger.info("  gold_dim_accounts: %d rows", cnt)
    cnt = read_delta_as_view(con, f"{gold_path}/dim_customers", "gold_dim_customers")
    logger.info("  gold_dim_customers: %d rows", cnt)
    _build_fact_transactions(con, gold_path)
    con.close()
    del con

    logger.info("Gold provisioning complete.")


def _build_dim_customers(con, gold_path: str) -> None:
    run_date = date.today().isoformat()
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_dim_customers AS
        SELECT
            ABS(hash(customer_id)) % {_INT64_MAX}      AS customer_sk,
            customer_id,
            gender,
            province,
            income_band,
            segment,
            CAST(risk_score AS INTEGER)                 AS risk_score,
            kyc_status,
            CASE
                WHEN FLOOR(DATEDIFF('day', dob, DATE '{run_date}') / 365.25) >= 65
                    THEN '65+'
                WHEN FLOOR(DATEDIFF('day', dob, DATE '{run_date}') / 365.25) >= 56
                    THEN '56-65'
                WHEN FLOOR(DATEDIFF('day', dob, DATE '{run_date}') / 365.25) >= 46
                    THEN '46-55'
                WHEN FLOOR(DATEDIFF('day', dob, DATE '{run_date}') / 365.25) >= 36
                    THEN '36-45'
                WHEN FLOOR(DATEDIFF('day', dob, DATE '{run_date}') / 365.25) >= 26
                    THEN '26-35'
                WHEN FLOOR(DATEDIFF('day', dob, DATE '{run_date}') / 365.25) >= 18
                    THEN '18-25'
                ELSE NULL
            END                                         AS age_band
        FROM silver_customers
        WHERE customer_id IS NOT NULL
    """)
    write_delta(con, "SELECT * FROM gold_dim_customers",
                Path(gold_path) / "dim_customers")
    cnt = con.execute("SELECT COUNT(*) FROM gold_dim_customers").fetchone()[0]
    logger.info("  -> gold/dim_customers: %d rows", cnt)


def _build_dim_accounts(con, gold_path: str) -> None:
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_dim_accounts AS
        SELECT
            ABS(hash(sa.account_id)) % {_INT64_MAX}     AS account_sk,
            sa.account_id,
            sa.customer_ref                              AS customer_id,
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
    write_delta(con, "SELECT * FROM gold_dim_accounts",
                Path(gold_path) / "dim_accounts")
    cnt = con.execute("SELECT COUNT(*) FROM gold_dim_accounts").fetchone()[0]
    logger.info("  -> gold/dim_accounts: %d rows", cnt)


def _build_fact_transactions(con, gold_path: str) -> None:
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_fact_transactions AS
        SELECT
            ABS(hash(st.transaction_id)) % {_INT64_MAX}     AS transaction_sk,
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
        INNER JOIN gold_dim_accounts  da ON st.account_id  = da.account_id
        INNER JOIN gold_dim_customers dc ON da.customer_id = dc.customer_id
        WHERE st.transaction_id   IS NOT NULL
          AND st.amount           IS NOT NULL
          AND st.transaction_type IS NOT NULL
    """)
    write_delta(con, "SELECT * FROM gold_fact_transactions",
                Path(gold_path) / "fact_transactions")
    cnt = con.execute("SELECT COUNT(*) FROM gold_fact_transactions").fetchone()[0]
    logger.info("  -> gold/fact_transactions: %d rows", cnt)