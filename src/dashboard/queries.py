"""Dashboard reads: empty storage is valid; failed reads raise, never look healthy."""
import json
import re
from datetime import date
import duckdb
import streamlit as st
from src.config.settings import get_settings
from src.config.aws_client import configure_duckdb_s3
from src.config.storage import object_paths, sql_files
from src.producer.state_manager import load_state

def _settings(namespace=None):
    settings=get_settings()
    if namespace is None:
        return settings
    if namespace != 'validation-20261208/' and not re.fullmatch(r'demo-interactive/[a-f0-9]{32}/',namespace):
        raise ValueError('Unknown dashboard dataset')
    overrides={'s3_prefix_'+k:namespace+k+'/' for k in ['bronze','silver','gold','quarantine','state']}
    overrides['s3_state_key']=namespace+'state/state.json'
    return settings.model_copy(update=overrides)

def _get_con():
    con = duckdb.connect()
    try:
        configure_duckdb_s3(con)
        con.execute("SET TimeZone='UTC'")
        return con
    except Exception:
        con.close()
        raise

def _frame(query, params=None):
    con = _get_con()
    try:
        return con.execute(query, params or []).fetchdf()
    finally:
        con.close()

def _gold_fact_path(namespace=None):
    s = _settings(namespace)
    return [p for p in object_paths(s.s3_prefix_gold, '.parquet') if p.endswith('/fact_transactions.parquet')]

def _basis_column(basis):
    if basis not in ('ingestion', 'event'):
        raise ValueError('Unknown date basis')
    return 'ingestion_timestamp' if basis == 'ingestion' else 'transaction_timestamp'

def _ingestion_window_clause(start_date, end_date, basis='ingestion'):
    column = _basis_column(basis)
    predicates = ["card_type = 'Credit'", "rule_version = 'credit-proxy-v2'"]
    if start_date:
        predicates.append(f"CAST({column} AS DATE) >= DATE '{start_date.isoformat()}'")
    if end_date:
        predicates.append(f"CAST({column} AS DATE) <= DATE '{end_date.isoformat()}'")
    if start_date and end_date and start_date > end_date:
        raise ValueError('Start date is after end date')
    return 'WHERE ' + ' AND '.join(predicates)

def _gold(sql, start_date=None, end_date=None, basis='ingestion', namespace=None):
    paths = _gold_fact_path(namespace)
    if not paths:
        return []
    where = _ingestion_window_clause(start_date, end_date, basis)
    return _frame(sql.format(source=f'read_parquet({sql_files(paths)}, union_by_name=true)', where=where)).to_dict(orient='records')

@st.cache_data(ttl=60)
def load_ingestion_date_bounds(basis='ingestion', namespace=None):
    column = _basis_column(basis)
    rows = _gold(f'SELECT CAST(MIN({column}) AS DATE) AS first, CAST(MAX({column}) AS DATE) AS last FROM {{source}} {{where}}',namespace=namespace)
    if not rows:
        return None, None
    import pandas as pd
    return tuple(None if pd.isna(rows[0][k]) else pd.Timestamp(rows[0][k]).date() for k in ('first','last'))

def _count(paths, json_input=False):
    if not paths:
        return 0
    reader = 'read_json_auto' if json_input else 'read_parquet'
    return int(_frame(f'SELECT COUNT(*) AS n FROM {reader}({sql_files(paths)}, union_by_name=true)').iloc[0]['n'])

@st.cache_data(ttl=60)
def load_pipeline_health(namespace=None):
    s = _settings(namespace)
    bronze = _count(object_paths(s.s3_prefix_bronze, '.parquet'))
    silver = _count(object_paths(s.s3_prefix_silver, '.parquet'))
    quarantine = _count(object_paths(s.s3_prefix_quarantine, '.json'), True)
    state = load_state(s.s3_state_key)
    gap = bronze - silver - quarantine
    return dict(bronze_total=bronze, silver_total=silver, quarantine_total=quarantine,
        reconciliation_gap=gap, health_score=round(silver/bronze*100,1) if bronze else 0,
        last_success=state.get('last_run'), pending_batch=(state.get('pending') or {}).get('batch_id'))

@st.cache_data(ttl=60)
def load_error_breakdown(namespace=None):
    paths = object_paths(_settings(namespace).s3_prefix_quarantine, '.json')
    if not paths:
        return []
    return _frame(f"SELECT COALESCE(error_code,'UNKNOWN') AS error_code, COUNT(*) AS count FROM read_json_auto({sql_files(paths)}, union_by_name=true) GROUP BY 1 ORDER BY 2 DESC").to_dict(orient='records')

@st.cache_data(ttl=60)
def load_quarantine_records(limit=200, filter_error=None, namespace=None):
    paths = object_paths(_settings(namespace).s3_prefix_quarantine, '.json')
    if not paths:
        return []
    where = 'WHERE error_code = ?' if filter_error else ''
    params = [filter_error, int(limit)] if filter_error else [int(limit)]
    rows = _frame(f"SELECT error_code, quarantine_timestamp, source_bronze_key, to_json(record) AS record_json FROM read_json_auto({sql_files(paths)}, union_by_name=true) {where} ORDER BY quarantine_timestamp DESC LIMIT ?",params)
    result=[]
    for row in rows.to_dict(orient='records'):
        rec=json.loads(row.pop('record_json'))
        result.append({**rec, 'error_code':row['error_code'],
            'error_description':row['error_code'].replace('_',' ').capitalize(),
            'quarantine_time':row['quarantine_timestamp'], 'source_batch':row['source_bronze_key'].split('/')[-1]})
    return result

@st.cache_data(ttl=60)
def load_risk_summary(start_date=None,end_date=None,basis='ingestion', namespace=None):
    return _gold('SELECT risk_label, COUNT(*) AS count, SUM(Amount) AS total_amount FROM {source} {where} GROUP BY 1 ORDER BY 2 DESC',start_date,end_date,basis,namespace)

_ACCOUNT_CTE = """WITH scoped AS (SELECT * FROM {source} {where}), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY "User", "Card" ORDER BY transaction_timestamp DESC, source_row_id DESC) AS rn,
        MAX(cur_ratio) OVER (PARTITION BY "User", "Card") AS peak_cur_ratio,
        SUM(CASE WHEN risk_label IN ('HIGH_RISK','CRITICAL_RISK') THEN 1 ELSE 0 END) OVER (PARTITION BY "User", "Card") AS flagged_transactions
    FROM scoped)
"""

@st.cache_data(ttl=60)
def load_risk_drivers(start_date=None,end_date=None,basis='ingestion', namespace=None):
    rows = _gold(_ACCOUNT_CTE + """SELECT COUNT(*) AS credit_transactions,
      COUNT(*) FILTER (WHERE risk_label IN ('HIGH_RISK','CRITICAL_RISK')) AS review_queue,
      COALESCE(SUM(Amount) FILTER (WHERE risk_label IN ('HIGH_RISK','CRITICAL_RISK')),0) AS review_exposure,
      COUNT(*) FILTER (WHERE rn=1 AND risk_label IN ('HIGH_RISK','CRITICAL_RISK')) AS review_accounts,
      COUNT(*) FILTER (WHERE flag_high_cur) AS high_cur_count,
      COUNT(*) FILTER (WHERE flag_subprime) AS subprime_count,
      COUNT(*) FILTER (WHERE flag_high_cur AND flag_subprime) AS dual_factor_count,
      COUNT(*) FILTER (WHERE flag_high_velocity) AS velocity_signal_count FROM ranked""",start_date,end_date,basis,namespace)
    return rows[0] if rows else {}

@st.cache_data(ttl=60)
def load_credit_review_accounts(limit=50,start_date=None,end_date=None,basis='ingestion', namespace=None):
    return _gold(_ACCOUNT_CTE + f"""SELECT "User" AS user_id, "Card" AS card_index,
        risk_label, peak_cur_ratio, cur_ratio AS latest_cur_ratio, flag_subprime AS has_subprime_signal,
        flagged_transactions, ingestion_timestamp AS latest_signal_at, transaction_timestamp AS latest_transaction_at,
        year(transaction_timestamp) AS signal_year, month(transaction_timestamp) AS signal_month,
        fico_score, credit_limit, card_type
        FROM ranked WHERE rn=1 AND risk_label IN ('HIGH_RISK','CRITICAL_RISK')
        ORDER BY CASE WHEN risk_label='CRITICAL_RISK' THEN 0 ELSE 1 END, cur_ratio DESC LIMIT {int(limit)}""", start_date,end_date,basis,namespace)

@st.cache_data(ttl=60)
def load_recent_high_risk(limit=50,start_date=None,end_date=None,basis='ingestion', namespace=None):
    return _gold(f"""SELECT transaction_id, transaction_timestamp, ingestion_timestamp,
        Amount, CAST("Merchant Name" AS VARCHAR) AS "Merchant Name", CAST(MCC AS VARCHAR) AS MCC,
        risk_label, cur_ratio, flag_subprime, flag_high_velocity, is_fraud, "User", "Card"
        FROM {{source}} {{where}} AND risk_label IN ('HIGH_RISK','CRITICAL_RISK')
        ORDER BY ingestion_timestamp DESC, source_row_id DESC LIMIT {int(limit)}""",start_date,end_date,basis,namespace)

@st.cache_data(ttl=60)
def load_mcc_breakdown(start_date=None,end_date=None,basis='ingestion', namespace=None):
    return _gold('SELECT CAST(MCC AS VARCHAR) AS MCC, COUNT(*) AS txn_count, SUM(Amount) AS total_amount, AVG(cur_ratio) AS avg_cur FROM {source} {where} GROUP BY 1 ORDER BY total_amount DESC LIMIT 20',start_date,end_date,basis,namespace)

@st.cache_data(ttl=60)
def load_daily_trend(start_date=None,end_date=None,basis='ingestion', namespace=None):
    column = _basis_column(basis)
    return _gold(f"""SELECT DATE_TRUNC('day', CAST({column} AS TIMESTAMPTZ)) AS day,
        COUNT(*) AS txn_count, SUM(Amount) AS total_amount,
        COUNT(*) FILTER (WHERE risk_label IN ('HIGH_RISK','CRITICAL_RISK')) AS risk_count
        FROM {{source}} {{where}} GROUP BY 1 ORDER BY 1""",start_date,end_date,basis,namespace)
