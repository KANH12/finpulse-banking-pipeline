"""Credit-only, calendar-month accepted-spend proxy; not a balance or PD model."""
import math
import duckdb
import polars as pl
from src.config.settings import get_settings
from src.config.aws_client import configure_duckdb_s3
from src.config.storage import object_paths, sql_files

def _setup_duckdb_s3(con):
    configure_duckdb_s3(con)

def _compute_monthly_balance(con, composite_keys, txn_year, txn_month, exclude_silver_key=None):
    settings = get_settings()
    excluded = f"s3://{settings.s3_bucket}/{exclude_silver_key}"
    paths = [p for p in object_paths(settings.s3_prefix_silver, '.parquet') if p != excluded]
    if not paths or not composite_keys:
        return {}
    con.register('wanted_cards', pl.DataFrame({'composite_key':composite_keys}).to_pandas())
    rows = con.execute(f"""
        SELECT CAST("User" AS VARCHAR) || '_' || CAST("Card" AS VARCHAR) AS composite_key,
               SUM(Amount) AS total_spent
        FROM read_parquet({sql_files(paths)}, union_by_name=true)
        WHERE year(transaction_timestamp)=? AND month(transaction_timestamp)=?
          AND (CAST("User" AS VARCHAR) || '_' || CAST("Card" AS VARCHAR)) IN (SELECT composite_key FROM wanted_cards)
        GROUP BY 1
    """, [txn_year, txn_month]).fetchall()
    return dict(rows)

def _load_dims(con):
    settings = get_settings()
    cards = f"s3://{settings.s3_bucket}/{settings.raw_cards_key}".replace("'", "''")
    users = f"s3://{settings.s3_bucket}/{settings.raw_users_key}".replace("'", "''")
    con.execute(f"CREATE VIEW dim_cards AS SELECT * FROM read_parquet('{cards}')")
    # Stable physical identity works for both legacy raw users and new uploads.
    con.execute(f"CREATE VIEW dim_users AS SELECT * EXCLUDE(file_row_number), file_row_number AS user_id FROM read_parquet('{users}', file_row_number=true)")
    if con.execute('SELECT COUNT(*) FROM (SELECT "User", "CARD INDEX" FROM dim_cards GROUP BY 1,2 HAVING COUNT(*)>1)').fetchone()[0]:
        raise ValueError('Duplicate User/Card dimension keys')

def run_tier2(df: pl.DataFrame, exclude_silver_key=None):
    settings = get_settings()
    con = duckdb.connect()
    try:
        _setup_duckdb_s3(con)
        con.execute("SET TimeZone='UTC'")
        _load_dims(con)
        df = df.with_row_index('_input_order').with_columns(
            (pl.col('User').cast(pl.String)+'_'+pl.col('Card').cast(pl.String)).alias('composite_key'))
        con.register('batch_df', df.to_pandas())
        enriched = con.execute("""
            SELECT b.*, TRY_CAST(REPLACE(REPLACE(c."Credit Limit", '$', ''), ',', '') AS DOUBLE) AS credit_limit,
                   u."FICO Score" AS fico_score, c."Card Type" AS card_type
            FROM batch_df b
            LEFT JOIN dim_cards c ON b."User"=c."User" AND b."Card"=c."CARD INDEX"
            LEFT JOIN dim_users u ON b."User"=u.user_id
        """).pl()
        order = ['transaction_timestamp'] + (['source_row_id'] if 'source_row_id' in enriched.columns else ['_input_order'])
        enriched = enriched.sort(order)
        balances = {}
        rows = []
        for row in enriched.iter_rows(named=True):
            key, ts = row['composite_key'], row['transaction_timestamp']
            month = (ts.year, ts.month)
            if month not in balances:
                balances[month] = _compute_monthly_balance(con, df['composite_key'].unique().to_list(), *month, exclude_silver_key)
            spent = balances[month].get(key, 0.0)
            limit, fico, kind = row['credit_limit'], row['fico_score'], row['card_type']
            known_type = kind in ('Credit', 'Debit', 'Debit (Prepaid)')
            valid_limit = limit is not None and math.isfinite(limit) and limit > 0
            valid_fico = fico is not None and 300 <= fico <= 850
            error = None
            if not known_type or (kind == 'Credit' and (not valid_limit or not valid_fico)):
                error = 'MISSING_OR_INVALID_CREDIT_PROFILE'
            elif kind == 'Credit' and row['Amount'] > limit:
                error = 'EXCEEDS_CREDIT_LIMIT'
            cur = (spent + row['Amount']) / limit if kind == 'Credit' and valid_limit else None
            high = bool(cur is not None and cur > settings.cur_high_risk_threshold and not error)
            subprime = bool(kind == 'Credit' and valid_fico and fico < settings.fico_subprime_cutoff and not error)
            label = ('INSUFFICIENT_DATA' if error else 'NOT_APPLICABLE' if kind != 'Credit' else
                     'CRITICAL_RISK' if high and subprime else 'HIGH_RISK' if high else 'SUBPRIME_RISK' if subprime else 'NORMAL')
            row.update(cur_ratio=cur, flag_high_cur=high, flag_subprime=subprime,
                       risk_label=label, tier2_error_code=error, rule_version='credit-proxy-v2')
            # Rejected transactions do not contribute to subsequent accepted spend.
            if not error:
                balances[month][key] = spent + row['Amount']
            rows.append(row)
        schema = {**enriched.schema, 'cur_ratio':pl.Float64, 'flag_high_cur':pl.Boolean,
                  'flag_subprime':pl.Boolean, 'risk_label':pl.String,
                  'tier2_error_code':pl.String, 'rule_version':pl.String}
        result = pl.DataFrame(rows, schema=schema).drop('_input_order')
        return result.filter(pl.col('tier2_error_code').is_null()), result.filter(pl.col('tier2_error_code').is_not_null())
    finally:
        con.close()
