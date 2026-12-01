import json
import logging
from datetime import date

import duckdb
import streamlit as st
from src.config.settings import get_settings
from src.config.aws_client import configure_duckdb_s3


logger = logging.getLogger(__name__)


def _get_con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    configure_duckdb_s3(con)
    return con


def _gold_fact_path() -> str:
    settings = get_settings()
    return (
        f"s3://{settings.s3_bucket}/{settings.s3_prefix_gold}"
        "year=*/month=*/fact_transactions.parquet"
    )


def _ingestion_window_clause(start_date: date | None, end_date: date | None) -> str:
    """Return a Gold predicate for an operational ingestion-date filter."""
    predicates = []
    if start_date:
        predicates.append(
            f"CAST(ingestion_timestamp AS DATE) >= DATE '{start_date.isoformat()}'"
        )
    if end_date:
        predicates.append(
            f"CAST(ingestion_timestamp AS DATE) <= DATE '{end_date.isoformat()}'"
        )
    return f"WHERE {' AND '.join(predicates)}" if predicates else ""


def _count_query(con: duckdb.DuckDBPyConnection, query: str) -> int:
    """Run a scalar count query and safely handle an empty result."""
    row = con.execute(query).fetchone()
    return int(row[0]) if row is not None else 0


@st.cache_data(ttl=60)
def load_ingestion_date_bounds() -> tuple[date | None, date | None]:
    """Return the operational date range currently present in Gold."""
    con = _get_con()
    try:
        row = con.execute(f"""
            SELECT
                CAST(MIN(ingestion_timestamp) AS DATE),
                CAST(MAX(ingestion_timestamp) AS DATE)
            FROM read_parquet('{_gold_fact_path()}', hive_partitioning=true)
        """).fetchone()
        return (row[0], row[1]) if row is not None else (None, None)
    except Exception:
        logger.exception("Failed to load ingestion date bounds")
        return None, None


@st.cache_data(ttl=60)
def load_pipeline_health() -> dict:
    settings = get_settings()
    con = _get_con()
    try:
        bronze = _count_query(con, f"""
            SELECT COUNT(*) AS total
            FROM read_parquet('s3://{settings.s3_bucket}/{settings.s3_prefix_bronze}*.parquet')
        """)
        silver = _count_query(con, f"""
            SELECT COUNT(*) AS total
            FROM read_parquet('s3://{settings.s3_bucket}/{settings.s3_prefix_silver}*.parquet')
        """)
        return {"bronze_total": bronze, "silver_total": silver, "health_score": round(silver / bronze * 100, 1) if bronze else 0}
    except Exception:
        logger.exception("Failed to load pipeline health metrics")
        return {"bronze_total": 0, "silver_total": 0, "health_score": 0}


@st.cache_data(ttl=60)
def load_error_breakdown() -> list[dict]:
    settings = get_settings()
    con = _get_con()
    try:
        result = con.execute(f"""
            SELECT
                COALESCE(error_code, 'UNKNOWN') AS error_code,
                COUNT(*) AS count
            FROM read_json_auto('s3://{settings.s3_bucket}/{settings.s3_prefix_quarantine}**/*.json')
            GROUP BY 1
            ORDER BY 2 DESC
        """).fetchdf()
        return result.to_dict(orient="records")
    except Exception:
        logger.exception("Failed to load quarantine error breakdown")
        return []


@st.cache_data(ttl=60)
def load_quarantine_records(limit: int = 200, filter_error: str | None = None) -> list[dict]:
    """
    Load quarantine records and flatten nested 'record' field for display.
    Each row returned has: error_code, error_description, quarantine_timestamp,
    source_bronze_key, plus all transaction fields from record.*.
    """
    settings = get_settings()
    con = _get_con()

    ERROR_DESCRIPTIONS = {
        "NULL_CRITICAL_FIELD":      "Missing required field (User / Card / Amount is null)",
        "INVALID_AMOUNT":           "Amount is zero or negative — invalid transaction value",
        "FUTURE_TIMESTAMP":         "Transaction timestamp is in the future — clock skew or bad data",
        "DUPLICATE_TRANSACTION":    "Duplicate detected — same transaction already exists in Gold",
        "EXCEEDS_CREDIT_LIMIT":     "Transaction amount exceeds card credit limit",
    }

    try:
        where_clause = f"WHERE error_code = '{filter_error}'" if filter_error else ""
        raw = con.execute(f"""
            SELECT
                error_code,
                quarantine_timestamp,
                source_bronze_key,
                to_json(record) AS record_json
            FROM read_json_auto('s3://{settings.s3_bucket}/{settings.s3_prefix_quarantine}**/*.json')
            {where_clause}
            ORDER BY quarantine_timestamp DESC
            LIMIT {limit}
        """).fetchall()

        rows = []
        for error_code, quarantine_timestamp, source_bronze_key, record_json in raw:
            try:
                rec = json.loads(record_json) if record_json else {}
            except (TypeError, json.JSONDecodeError):
                rec = {}
            row = {
                "error_code":        error_code,
                "error_description": ERROR_DESCRIPTIONS.get(error_code, "Unknown error"),
                "quarantine_time":   quarantine_timestamp,
                "source_batch":      str(source_bronze_key).split("/")[-1],
            }
            if isinstance(rec, dict):
                row.update(rec)
            rows.append(row)
        return rows
    except Exception:
        logger.exception("Failed to load quarantine records")
        return []


@st.cache_data(ttl=60)
def load_risk_summary(
    start_date: date | None = None, end_date: date | None = None
) -> list[dict]:
    con = _get_con()
    try:
        result = con.execute(f"""
            SELECT
                risk_label,
                COUNT(*) AS count,
                SUM(Amount) AS total_amount
            FROM read_parquet('{_gold_fact_path()}',
                              hive_partitioning=true)
            {_ingestion_window_clause(start_date, end_date)}
            GROUP BY risk_label
            ORDER BY count DESC
        """).fetchdf()
        return result.to_dict(orient="records")
    except Exception:
        return []
@st.cache_data(ttl=60)
def load_risk_drivers(
    start_date: date | None = None, end_date: date | None = None
) -> dict:
    """Return the signals that explain the current review queue."""
    con = _get_con()
    try:
        return con.execute(f"""
            SELECT
                COUNT(*) FILTER (
                    WHERE risk_label IN ('HIGH_RISK', 'CRITICAL_RISK')
                ) AS review_queue,
                COALESCE(SUM(Amount) FILTER (
                    WHERE risk_label IN ('HIGH_RISK', 'CRITICAL_RISK')
                ), 0) AS review_exposure,
                COUNT(*) FILTER (WHERE flag_high_cur) AS high_cur_count,
                COUNT(*) FILTER (WHERE flag_subprime) AS subprime_count,
                COUNT(*) FILTER (
                    WHERE flag_high_cur AND flag_subprime
                ) AS dual_factor_count,
                COUNT(*) FILTER (WHERE flag_high_velocity) AS velocity_signal_count
            FROM read_parquet('{_gold_fact_path()}', hive_partitioning=true)
            {_ingestion_window_clause(start_date, end_date)}
        """).fetchdf().iloc[0].to_dict()
    except Exception:
        logger.exception("Failed to load risk driver summary")
        return {}


@st.cache_data(ttl=60)
def load_recent_high_risk(
    limit: int = 50, start_date: date | None = None, end_date: date | None = None
) -> list[dict]:
    con = _get_con()
    try:
        result = con.execute(f"""
            SELECT
                transaction_id,
                transaction_timestamp,
                ingestion_timestamp,
                Amount,
                "Merchant Name",
                MCC,
                risk_label,
                cur_ratio,
                flag_subprime,
                flag_high_velocity,
                is_fraud
            FROM read_parquet('{_gold_fact_path()}',
                              hive_partitioning=true)
            WHERE risk_label IN ('HIGH_RISK', 'CRITICAL_RISK')
            {"AND " + _ingestion_window_clause(start_date, end_date).removeprefix("WHERE ") if start_date or end_date else ""}
            ORDER BY ingestion_timestamp DESC
            LIMIT {limit}
        """).fetchdf()
        return result.to_dict(orient="records")
    except Exception:
        return []
@st.cache_data(ttl=60)
def load_credit_review_accounts(
    limit: int = 50, start_date: date | None = None, end_date: date | None = None
) -> list[dict]:
    """Return one prioritised record per user-card account needing review.

    This is intentionally an account-review view, not a default prediction:
    the most severe observed transaction signal determines its priority.
    """
    con = _get_con()
    try:
        result = con.execute(f"""
            WITH account_signals AS (
                SELECT
                    "User" AS user_id,
                    "Card" AS card_index,
                    MAX(cur_ratio) AS peak_cur_ratio,
                    BOOL_OR(flag_subprime) AS has_subprime_signal,
                    COUNT(*) AS flagged_transactions,
                    MAX(ingestion_timestamp) AS latest_signal_at,
                    MAX(transaction_timestamp) AS latest_transaction_at,
                    MAX(CASE WHEN risk_label = 'CRITICAL_RISK' THEN 2 ELSE 1 END) AS priority
                FROM read_parquet('{_gold_fact_path()}', hive_partitioning=true)
                WHERE risk_label IN ('HIGH_RISK', 'CRITICAL_RISK')
                {"AND " + _ingestion_window_clause(start_date, end_date).removeprefix("WHERE ") if start_date or end_date else ""}
                GROUP BY 1, 2
            )
            SELECT
                user_id,
                card_index,
                peak_cur_ratio,
                has_subprime_signal,
                flagged_transactions,
                latest_signal_at,
                latest_transaction_at,
                CASE WHEN priority = 2 THEN 'CRITICAL_RISK' ELSE 'HIGH_RISK' END AS risk_label
            FROM account_signals
            ORDER BY priority DESC, peak_cur_ratio DESC, latest_signal_at DESC
            LIMIT {limit}
        """).fetchdf()
        return result.to_dict(orient="records")
    except Exception:
        logger.exception("Failed to load credit review accounts")
        return []

@st.cache_data(ttl=60)
def load_mcc_breakdown(
    start_date: date | None = None, end_date: date | None = None
) -> list[dict]:
    con = _get_con()
    try:
        result = con.execute(f"""
            SELECT
                MCC,
                COUNT(*) AS txn_count,
                SUM(Amount) AS total_amount,
                AVG(cur_ratio) AS avg_cur
            FROM read_parquet('{_gold_fact_path()}',
                              hive_partitioning=true)
            {_ingestion_window_clause(start_date, end_date)}
            GROUP BY MCC
            ORDER BY txn_count DESC
            LIMIT 20
        """).fetchdf()
        return result.to_dict(orient="records")
    except Exception:
        return []


@st.cache_data(ttl=60)
def load_daily_trend(
    start_date: date | None = None, end_date: date | None = None
) -> list[dict]:
    con = _get_con()
    try:
        result = con.execute(f"""
            SELECT
                DATE_TRUNC('day', CAST(ingestion_timestamp AS TIMESTAMPTZ)) AS day,
                COUNT(*) AS txn_count,
                SUM(Amount) AS total_amount,
                COUNT(*) FILTER (WHERE risk_label IN ('HIGH_RISK', 'CRITICAL_RISK')) AS risk_count
            FROM read_parquet('{_gold_fact_path()}',
                              hive_partitioning=true)
            {_ingestion_window_clause(start_date, end_date)}
            GROUP BY 1
            ORDER BY 1
        """).fetchdf()
        return result.to_dict(orient="records")
    except Exception:
        return []
