import sys
import os
sys.path.insert(0, os.path.dirname(__file__))
import json
import logging
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from transform import run_transformation
from provision import run_provisioning
from stream_ingest import run_stream_ingestion

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)

from ingest import run_ingestion, load_pipeline_config


def _write_dq_report(
    path: str,
    run_timestamp: str,
    source_record_counts: dict,
    dq_issues: dict,
    gold_layer_record_counts: dict,
    execution_duration_seconds: float,
    stage: str = "3",
) -> None:
    src_counts = {
        "accounts_raw":     source_record_counts.get("accounts",     0),
        "transactions_raw": source_record_counts.get("transactions", 0),
        "customers_raw":    source_record_counts.get("customers",    0),
    }

    # which source population to use as the denominator per issue type
    _denom = {
        "DUPLICATE_DEDUPED":          src_counts["transactions_raw"],
        "ORPHANED_ACCOUNT":           src_counts["transactions_raw"],
        "TYPE_MISMATCH":              src_counts["transactions_raw"],
        "TYPE_MISMATCH_CAST_OK":      src_counts["transactions_raw"],
        "TYPE_MISMATCH_CAST_FAIL":    src_counts["transactions_raw"],
        "DATE_FORMAT":                src_counts["transactions_raw"],
        "CURRENCY_VARIANT":           src_counts["transactions_raw"],
        "NULL_REQUIRED":              src_counts["transactions_raw"],
        "NULL_REQUIRED_ACCOUNTS":     src_counts["accounts_raw"],
        "NULL_REQUIRED_TRANSACTIONS": src_counts["transactions_raw"],
    }

    _quarantine = {"QUARANTINE", "QUARANTINED", "EXCLUDED_NULL_PK", "EXCLUDED_CAST_FAILED"}

    issues_array = []
    for issue_type, info in dq_issues.items():
        affected = info.get("records_affected", 0)
        action   = info.get("handling_action", "FLAG")
        denom    = _denom.get(issue_type, src_counts["transactions_raw"]) or 1
        issues_array.append({
            "issue_type":          issue_type,
            "records_affected":    affected,
            "percentage_of_total": round(affected / denom * 100, 2),
            "handling_action":     action,
            "records_in_output":   0 if action.upper() in _quarantine else affected,
        })

    report = {
        "$schema": "nedbank-de-challenge/dq-report/v1",
        "run_timestamp": run_timestamp,
        "stage": stage,
        "source_record_counts": src_counts,
        "dq_issues": issues_array,
        "gold_layer_record_counts": gold_layer_record_counts,
        "execution_duration_seconds": int(round(execution_duration_seconds)),
    }

    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w") as fh:
        json.dump(report, fh, indent=2)
    logging.info("DQ report written to %s", path)


def main() -> None:
    t0 = time.monotonic()
    run_timestamp = datetime.now(tz=timezone.utc).isoformat()

    cfg = load_pipeline_config()

    logging.info("=== Stage 1: Bronze ingestion ===")
    run_ingestion(cfg)

    logging.info("=== Stage 2: Silver transformation ===")
    transform_result = run_transformation(cfg)

    logging.info("=== Stage 3: Gold provisioning ===")
    gold_counts = run_provisioning(cfg)

    logging.info("=== Stage 4: Stream ingestion ===")
    run_stream_ingestion(cfg)

    elapsed = time.monotonic() - t0

    logging.info("=== Writing DQ report ===")
    _write_dq_report(
        path=cfg["output"].get("dq_report_path", "data/output/dq_report.json"),
        run_timestamp=run_timestamp,
        source_record_counts=transform_result["source_record_counts"],
        dq_issues=transform_result["dq_issues"],
        gold_layer_record_counts=gold_counts,
        execution_duration_seconds=elapsed,
        stage="3",
    )

    tmp_out = Path("/data/output/tmp")
    if tmp_out.exists():
        shutil.rmtree(tmp_out, ignore_errors=True)
        logging.info("cleaned up data/output/tmp/")

    logging.info("=== Pipeline complete (%.1fs) ===", elapsed)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logging.exception("pipeline failed")
        sys.exit(1)
