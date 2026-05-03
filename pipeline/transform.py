import json
import logging
import shutil
from pathlib import Path

import yaml

from db import get_conn, write_delta, read_delta_as_view
from ingest import load_pipeline_config

logger = logging.getLogger(__name__)

_DQ_RULES_PATH  = Path(__file__).parent.parent / "config" / "dq_rules.yaml"
_TEMP_DEDUPED   = "/data/output/tmp/tx_deduped"
_QUARANTINE_LOG = "/data/output/quarantine_log.jsonl"

# date parsing — supports ISO, DD/MM/YYYY, and epoch-seconds
DATE_NORMALISE = r"""
    CASE
        WHEN TRIM('"' FROM CAST({col} AS VARCHAR)) ~ '^\d{{4}}-\d{{2}}-\d{{2}}$'
            THEN strptime(TRIM('"' FROM CAST({col} AS VARCHAR)), '%Y-%m-%d')::DATE
        WHEN TRIM('"' FROM CAST({col} AS VARCHAR)) ~ '^\d{{2}}/\d{{2}}/\d{{4}}$'
            THEN strptime(TRIM('"' FROM CAST({col} AS VARCHAR)), '%d/%m/%Y')::DATE
        WHEN TRIM('"' FROM CAST({col} AS VARCHAR)) ~ '^\d{{9,10}}$'
            THEN epoch_ms(CAST(TRIM('"' FROM CAST({col} AS VARCHAR)) AS BIGINT) * 1000)::DATE
        ELSE NULL
    END
"""

# true when a value is present but none of the accepted formats match
DATE_FORMAT_FLAG = r"""
    (
        {col} IS NOT NULL
        AND TRIM(CAST({col} AS VARCHAR)) != ''
        AND (
            TRIM('"' FROM CAST({col} AS VARCHAR)) !~ '^\d{{4}}-\d{{2}}-\d{{2}}$'
            AND TRIM('"' FROM CAST({col} AS VARCHAR)) !~ '^\d{{2}}/\d{{2}}/\d{{4}}$'
            AND TRIM('"' FROM CAST({col} AS VARCHAR)) !~ '^\d{{9,10}}$'
        )
    )
"""


def load_dq_rules(path: Path = _DQ_RULES_PATH) -> dict:
    with open(path) as fh:
        return yaml.safe_load(fh)


def _build_currency_sql(rules: dict) -> tuple[str, str]:
    norm    = rules.get("currency_normalisation", {})
    target  = norm.get("target_value", "ZAR")
    variants = [str(v).upper() for v in (norm.get("variants") or [])]
    known   = "', '".join([target.upper()] + variants)
    norm_sql    = f"CASE WHEN upper(trim(currency)) IN ('{known}') THEN '{target}' ELSE currency END"
    variant_sql = f"(upper(trim(currency)) != '{target}' AND upper(trim(currency)) IN ('{known}'))"
    return norm_sql, variant_sql


def _build_null_required_sql(rules: dict) -> str:
    fields = rules.get("null_checks", {}).get("fact_transactions", {}).get("fields", [])
    if not fields:
        return "FALSE"
    return " OR ".join(f"({f} IS NULL OR TRIM(CAST({f} AS VARCHAR)) = '')" for f in fields)


def _build_type_mismatch_sql(rules: dict) -> str:
    fields = rules.get("type_checks", {}).get("fact_transactions", {}).get("fields", {})
    if "amount" not in fields:
        return "FALSE"
    return (
        "(TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '') AS DECIMAL(18,2)) IS NULL"
        " AND amount IS NOT NULL AND TRIM(amount) != '')"
    )


def _build_domain_quarantine_sql(rules: dict) -> str:
    clauses = []
    for field, cfg in rules.get("domain_checks", {}).items():
        allowed = cfg.get("allowed", [])
        if allowed:
            vals = "', '".join(allowed)
            clauses.append(
                f"(UPPER(TRIM({field})) NOT IN ('{vals}')"
                f" AND {field} IS NOT NULL AND TRIM({field}) != '')"
            )
    return " OR ".join(clauses) if clauses else "FALSE"



def _build_handling_map(rules: dict) -> dict[str, str]:
    m = {}

    if dd := rules.get("duplicate_detection", {}):
        if dd.get("dq_flag"):
            m[dd["dq_flag"]] = dd.get("handling_action", "DEDUPLICATED_KEEP_FIRST")

    for cfg in (rules.get("null_checks") or {}).values():
        if isinstance(cfg, dict) and cfg.get("dq_flag"):
            m[cfg["dq_flag"]] = cfg.get("handling_action", "QUARANTINED")

    tc = (rules.get("type_checks") or {}).get("fact_transactions", {})
    if isinstance(tc, dict) and tc.get("dq_flag"):
        m[tc["dq_flag"]] = tc.get("handling_action_cast_ok", "CAST_TO_DECIMAL")

    for cfg in (rules.get("domain_checks") or {}).values():
        if isinstance(cfg, dict) and cfg.get("dq_flag"):
            m[cfg["dq_flag"]] = cfg.get("handling_action", "QUARANTINED")

    if dfc := rules.get("date_format_checks") or {}:
        if dfc.get("dq_flag"):
            m[dfc["dq_flag"]] = dfc.get("handling_action", "NORMALISED_DATE")

    if cn := rules.get("currency_normalisation") or {}:
        if cn.get("dq_flag"):
            m[cn["dq_flag"]] = cn.get("handling_action", "NORMALISED_CURRENCY")

    for check in (rules.get("referential_integrity") or {}).get("fact_transactions", []):
        if check.get("dq_flag"):
            m[check["dq_flag"]] = check.get("handling_action", "QUARANTINED")

    return m


def _log_quarantine(records: list[dict]) -> None:
    log = Path(_QUARANTINE_LOG)
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


def run_transformation(cfg: dict | None = None) -> dict:
    if cfg is None:
        cfg = load_pipeline_config()

    bronze = cfg["output"]["bronze_path"]
    silver = cfg["output"]["silver_path"]
    rules  = load_dq_rules()

    result: dict = {"source_record_counts": {}, "dq_issues": {}}

    con = get_conn()
    read_delta_as_view(con, f"{bronze}/customers", "bronze_customers")
    result["source_record_counts"]["customers"] = con.execute(
        "SELECT COUNT(*) FROM bronze_customers"
    ).fetchone()[0]
    date_fmt_customers = _transform_customers(con, silver)
    con.close()

    con = get_conn()
    read_delta_as_view(con, f"{bronze}/accounts",   "bronze_accounts")
    read_delta_as_view(con, f"{silver}/customers",  "silver_customers")
    result["source_record_counts"]["accounts"] = con.execute(
        "SELECT COUNT(*) FROM bronze_accounts"
    ).fetchone()[0]
    date_fmt_accounts, null_accounts = _transform_accounts(con, silver, rules)
    con.close()

    con = get_conn()
    read_delta_as_view(con, f"{bronze}/transactions", "bronze_transactions")
    result["source_record_counts"]["transactions"] = con.execute(
        "SELECT COUNT(*) FROM bronze_transactions"
    ).fetchone()[0]
    dupe_copies_removed = _transactions_pass1_dedup(con, rules)
    con.close()

    con = get_conn()
    read_delta_as_view(con, _TEMP_DEDUPED,          "tx_deduped")
    read_delta_as_view(con, f"{silver}/accounts",   "silver_accounts")
    tx_issues, quarantine_counts = _transactions_pass2_flag(con, silver, rules)
    con.close()

    if dupe_copies_removed:
        tx_issues["DUPLICATE_DEDUPED"] = dupe_copies_removed

    shutil.rmtree(Path(_TEMP_DEDUPED), ignore_errors=True)

    total_date_fmt    = tx_issues.pop("DATE_FORMAT", 0) + date_fmt_customers + date_fmt_accounts
    null_tx           = quarantine_counts.pop("NULL_REQUIRED", 0)
    total_null        = null_tx + null_accounts
    handling          = _build_handling_map(rules)
    tc_rules          = (rules.get("type_checks") or {}).get("fact_transactions", {})

    issue_counts = dict(tx_issues)
    if total_date_fmt:
        issue_counts["DATE_FORMAT"] = total_date_fmt
    if total_null:
        issue_counts["NULL_REQUIRED"] = total_null

    for code, count in issue_counts.items():
        if not count:
            continue
        if code == "TYPE_MISMATCH_CAST_OK":
            result["dq_issues"][code] = {
                "records_affected": count,
                "handling_action":  tc_rules.get("handling_action_cast_ok", "CAST_TO_DECIMAL"),
            }
        elif code == "TYPE_MISMATCH_CAST_FAIL":
            result["dq_issues"][code] = {
                "records_affected": count,
                "handling_action":  tc_rules.get("handling_action_cast_fail", "EXCLUDED_CAST_FAILED"),
            }
        else:
            result["dq_issues"][code] = {
                "records_affected": count,
                "handling_action":  handling.get(code, "QUARANTINED"),
            }

    if total_null:
        result["dq_issues"]["NULL_REQUIRED"] = {
            "records_affected": total_null,
            "handling_action":  (rules.get("null_checks", {})
                                      .get("fact_transactions", {})
                                      .get("handling_action", "QUARANTINED")),
        }

    result["quarantine_counts"] = {"NULL_REQUIRED": total_null}
    return result


def _transform_customers(con, silver_path: str) -> int:
    dob_sql      = DATE_NORMALISE.format(col="dob")
    dob_flag_sql = DATE_FORMAT_FLAG.format(col="dob")

    con.execute(f"""
        CREATE OR REPLACE VIEW silver_customers AS
        WITH deduped AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ingestion_timestamp) AS rn
            FROM bronze_customers WHERE customer_id IS NOT NULL AND TRIM(customer_id) != ''
        )
        SELECT
            customer_id, id_number, first_name, last_name,
            ({dob_sql})::DATE                AS dob,
            UPPER(TRIM(gender))              AS gender,
            TRIM(province)                   AS province,
            UPPER(TRIM(income_band))         AS income_band,
            UPPER(TRIM(segment))             AS segment,
            TRY_CAST(risk_score AS INTEGER)  AS risk_score,
            UPPER(TRIM(kyc_status))          AS kyc_status,
            product_flags,
            TRY_CAST(ingestion_timestamp AS TIMESTAMP WITH TIME ZONE) AS ingestion_timestamp,
            ({dob_flag_sql})                 AS _date_format_flag
        FROM deduped WHERE rn = 1
    """)

    date_fmt_count = con.execute(
        "SELECT COUNT(*) FROM silver_customers WHERE _date_format_flag"
    ).fetchone()[0]

    write_delta(con, "SELECT * EXCLUDE (_date_format_flag) FROM silver_customers",
                Path(silver_path) / "customers")
    logger.info("  customers DATE_FORMAT issues: %d", date_fmt_count)
    return date_fmt_count


def _transform_accounts(con, silver_path: str, rules: dict) -> tuple[int, int]:
    open_date_sql      = DATE_NORMALISE.format(col="open_date")
    last_act_sql       = DATE_NORMALISE.format(col="last_activity_date")
    open_date_flag_sql = DATE_FORMAT_FLAG.format(col="open_date")
    last_act_flag_sql  = DATE_FORMAT_FLAG.format(col="last_activity_date")

    null_fields  = rules.get("null_checks", {}).get("accounts", {}).get("fields", ["account_id"])
    null_clauses = " OR ".join(
        f"({f} IS NULL OR TRIM(CAST({f} AS VARCHAR)) = '')" for f in null_fields
    )

    con.execute(f"""
        CREATE OR REPLACE VIEW accounts_classified AS
        WITH cleaned AS (
            SELECT *, ({null_clauses}) AS _null_required_flag
            FROM bronze_accounts
        ),
        deduped AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY ingestion_timestamp) AS rn
            FROM cleaned WHERE NOT _null_required_flag
        ),
        linked AS (
            SELECT d.*,
                CASE WHEN sc.customer_id IS NOT NULL THEN 'VALID' ELSE 'ORPHANED' END AS customer_link_status
            FROM deduped d
            LEFT JOIN silver_customers sc ON d.customer_ref = sc.customer_id
            WHERE d.rn = 1
        )
        SELECT
            account_id, customer_ref,
            UPPER(TRIM(account_type))    AS account_type,
            UPPER(TRIM(account_status))  AS account_status,
            ({open_date_sql})::DATE      AS open_date,
            UPPER(TRIM(product_tier))    AS product_tier,
            mobile_number,
            UPPER(TRIM(digital_channel)) AS digital_channel,
            TRY_CAST(credit_limit    AS DECIMAL(18,2)) AS credit_limit,
            TRY_CAST(current_balance AS DECIMAL(18,2)) AS current_balance,
            ({last_act_sql})::DATE       AS last_activity_date,
            customer_link_status,
            TRY_CAST(ingestion_timestamp AS TIMESTAMP WITH TIME ZONE) AS ingestion_timestamp,
            ({open_date_flag_sql} OR {last_act_flag_sql}) AS _date_format_flag
        FROM linked
    """)

    date_fmt_count = con.execute(
        "SELECT COUNT(*) FROM accounts_classified WHERE _date_format_flag"
    ).fetchone()[0]
    null_count = con.execute(
        f"SELECT COUNT(*) FROM bronze_accounts WHERE {null_clauses}"
    ).fetchone()[0]

    if null_count:
        _log_quarantine([{
            "source": "accounts.csv",
            "issue":  "NULL_REQUIRED",
            "field":  "account_id",
            "count":  null_count,
            "reason": "account_id is null or empty",
        }])
        logger.warning("  accounts NULL_REQUIRED quarantined: %d rows", null_count)

    write_delta(con, "SELECT * EXCLUDE (_date_format_flag) FROM accounts_classified",
                Path(silver_path) / "accounts")
    logger.info("  accounts DATE_FORMAT issues: %d", date_fmt_count)
    return date_fmt_count, null_count


def _transactions_pass1_dedup(con, rules: dict) -> int:
    tx_date_sql       = DATE_NORMALISE.format(col="transaction_date")
    tx_date_flag_sql  = DATE_FORMAT_FLAG.format(col="transaction_date")
    currency_sql, currency_variant_sql = _build_currency_sql(rules)
    null_sql          = _build_null_required_sql(rules)
    type_mismatch_sql = _build_type_mismatch_sql(rules)
    domain_sql        = _build_domain_quarantine_sql(rules)

    # materialise immediately — stacked views on a PyArrow dataset can't spill;
    # a TABLE gives DuckDB a concrete spill point for the downstream dedup join
    con.execute(f"""
        CREATE OR REPLACE TABLE tx_typed AS
        SELECT
            transaction_id,
            account_id,
            ({null_sql})                                                          AS _null_required,
            ({domain_sql})                                                        AS _domain_invalid,
            ({tx_date_sql})::DATE                                                 AS transaction_date_parsed,
            ({tx_date_flag_sql})                                                  AS _date_format_flag,
            transaction_time,
            TRY_CAST(({tx_date_sql})::VARCHAR || ' ' || transaction_time AS TIMESTAMP) AS transaction_timestamp,
            UPPER(TRIM(transaction_type))                                         AS transaction_type,
            merchant_category,
            merchant_subcategory,
            TRY_CAST(REPLACE(REPLACE(amount, ',', '.'), ' ', '') AS DECIMAL(18,2)) AS amount,
            ({type_mismatch_sql})                                                 AS _type_mismatch_flag,
            ({currency_sql})                                                      AS currency,
            ({currency_variant_sql})                                              AS _currency_variant_flag,
            UPPER(TRIM(channel))                                                  AS channel,
            location_province                                                     AS province,
            ingestion_timestamp
        FROM bronze_transactions
        WHERE transaction_id IS NOT NULL AND TRIM(transaction_id) != ''
    """)

    # bronze dataset no longer needed — release the handle before the join
    con.unregister("bronze_transactions")

    con.execute("""
        CREATE OR REPLACE TABLE tx_deduped_mat AS
        WITH agg AS (
            SELECT
                transaction_id,
                COUNT(*) AS cnt,
                MIN(COALESCE(transaction_timestamp::VARCHAR, '9999')) AS canonical_ts,
                MIN(COALESCE(ingestion_timestamp::VARCHAR,   '9999')) AS canonical_ingestion
            FROM tx_typed
            GROUP BY transaction_id
        )
        SELECT t.*, (a.cnt > 1) AS _is_duplicate
        FROM tx_typed t
        INNER JOIN agg a
            ON  t.transaction_id = a.transaction_id
            AND COALESCE(t.transaction_timestamp::VARCHAR, '9999') = a.canonical_ts
            AND COALESCE(t.ingestion_timestamp::VARCHAR,   '9999') = a.canonical_ingestion
    """)

    total   = con.execute("SELECT COUNT(*) FROM tx_deduped_mat").fetchone()[0]
    unique  = con.execute("SELECT COUNT(DISTINCT transaction_id) FROM tx_deduped_mat").fetchone()[0]
    removed = total - unique
    logger.info("  tx dedup: %d total, %d unique, %d copies removed", total, unique, removed)

    con.execute("DROP TABLE tx_typed")
    write_delta(con, "SELECT * FROM tx_deduped_mat", _TEMP_DEDUPED)
    return removed


def _transactions_pass2_flag(
    con, silver_path: str, rules: dict
) -> tuple[dict[str, int], dict[str, int]]:
    null_count = con.execute(
        "SELECT COUNT(*) FROM tx_deduped WHERE _null_required"
    ).fetchone()[0]

    if null_count:
        sample = con.execute(
            "SELECT transaction_id FROM tx_deduped WHERE _null_required LIMIT 100"
        ).fetchall()
        _log_quarantine([{
            "source": "transactions.jsonl",
            "issue":  "NULL_REQUIRED",
            "count":  null_count,
            "reason": "one or more required fields are null or empty",
            "sample_transaction_ids": [r[0] for r in sample if r[0]],
        }])
        logger.warning("  transactions NULL_REQUIRED quarantined: %d rows", null_count)

    # orphan check as a LEFT JOIN — NOT EXISTS on 3M rows is a correlated
    # subquery evaluated per-row; this lets DuckDB use a hash join instead
    con.execute("""
        CREATE OR REPLACE TABLE silver_transactions AS
        SELECT
            t.transaction_id,
            t.account_id,
            t.transaction_date_parsed   AS transaction_date,
            t.transaction_time,
            t.transaction_timestamp,
            t.transaction_type,
            t.merchant_category,
            t.merchant_subcategory,
            t.amount,
            t.currency,
            t.channel,
            t.province,
            sa.customer_ref             AS resolved_customer_ref,
            TRY_CAST(t.ingestion_timestamp AS TIMESTAMP WITH TIME ZONE) AS ingestion_timestamp,
            CASE
                WHEN t._is_duplicate          THEN 'DUPLICATE_DEDUPED'
                WHEN t._type_mismatch_flag    THEN 'TYPE_MISMATCH'
                WHEN t._date_format_flag      THEN 'DATE_FORMAT'
                WHEN t._currency_variant_flag THEN 'CURRENCY_VARIANT'
                WHEN sa.account_id IS NULL    THEN 'ORPHANED_ACCOUNT'
                ELSE NULL
            END AS dq_flag
        FROM tx_deduped t
        LEFT JOIN silver_accounts sa ON t.account_id = sa.account_id
        WHERE NOT t._null_required
          AND NOT t._domain_invalid
    """)

    con.execute("DROP TABLE IF EXISTS tx_deduped_mat")

    write_delta(con, "SELECT * FROM silver_transactions", Path(silver_path) / "transactions")

    rows = con.execute(
        "SELECT dq_flag, COUNT(*) FROM silver_transactions WHERE dq_flag IS NOT NULL GROUP BY dq_flag"
    ).fetchall()
    flagged = {row[0]: row[1] for row in rows}

    if tm := flagged.pop("TYPE_MISMATCH", 0):
        cast_ok = con.execute(
            "SELECT COUNT(*) FROM silver_transactions WHERE dq_flag = 'TYPE_MISMATCH' AND amount IS NOT NULL"
        ).fetchone()[0]
        if cast_ok:
            flagged["TYPE_MISMATCH_CAST_OK"] = cast_ok
        if cast_fail := tm - cast_ok:
            flagged["TYPE_MISMATCH_CAST_FAIL"] = cast_fail

    total     = con.execute("SELECT COUNT(*) FROM silver_transactions").fetchone()[0]
    n_flagged = sum(flagged.values())
    logger.info("  silver_transactions: %d total, %d flagged, %d clean",
                total, n_flagged, total - n_flagged)

    return flagged, {"NULL_REQUIRED": null_count}
