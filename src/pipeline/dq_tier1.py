import duckdb
import polars as pl
from src.config.settings import get_settings
from src.config.aws_client import configure_duckdb_s3
from src.config.storage import object_paths, sql_files

def _load_gold_transaction_ids(con, exclude_silver_key=None) -> None:
    """Use accepted Silver, including batches not yet materialised into Gold."""
    settings = get_settings()
    excluded = f"s3://{settings.s3_bucket}/{exclude_silver_key}"
    paths = [p for p in object_paths(settings.s3_prefix_silver, '.parquet') if p != excluded]
    if paths:
        con.execute(f"CREATE OR REPLACE VIEW gold_txn AS SELECT transaction_id FROM read_parquet({sql_files(paths)}, union_by_name=true)")
    else:
        con.execute("CREATE OR REPLACE VIEW gold_txn AS SELECT NULL::VARCHAR AS transaction_id WHERE false")

def run_tier1(df: pl.DataFrame, exclude_silver_key=None) -> tuple[pl.DataFrame, pl.DataFrame]:
    con = duckdb.connect()
    try:
        configure_duckdb_s3(con)
        _load_gold_transaction_ids(con, exclude_silver_key)
        # Immutable source identity prevents false collisions between legitimate
        # transactions sharing customer/card/time/amount. Fallback is for fixtures.
        if 'source_row_id' in df.columns:
            identity = pl.lit('source_') + pl.col('source_row_id').cast(pl.String)
        else:
            identity = pl.concat_str([pl.col(c).cast(pl.String) for c in
                ['User', 'Card', 'transaction_timestamp', 'Amount']], separator='_')
        df = df.with_columns(identity.alias('transaction_id'))
        con.register('batch_ids', df.select('transaction_id').to_pandas())
        known = con.execute('SELECT b.transaction_id FROM batch_ids b JOIN gold_txn g USING(transaction_id)').fetchdf()
        seen = set(known['transaction_id'].tolist())
        duplicate = []
        for identity in df['transaction_id'].to_list():
            duplicate.append(identity in seen if identity is not None else False)
            seen.add(identity)
        df = df.with_columns(pl.Series('flag_duplicate', duplicate))
        source_error = (pl.col('errors').cast(pl.String).fill_null('').str.strip_chars() != ''
                        if 'errors' in df.columns else pl.lit(False))
        df = df.with_columns(source_error.alias('flag_source_error'))
        df = df.with_columns(
            pl.when(pl.col('flag_null_field')).then(pl.lit('NULL_CRITICAL_FIELD'))
            .when(pl.col('flag_negative_amount')).then(pl.lit('INVALID_AMOUNT'))
            .when(pl.col('flag_future_timestamp')).then(pl.lit('FUTURE_TIMESTAMP'))
            .when(pl.col('flag_source_error')).then(pl.lit('SOURCE_TRANSACTION_ERROR'))
            .when(pl.col('flag_duplicate')).then(pl.lit('DUPLICATE_TRANSACTION'))
            .otherwise(pl.lit(None, dtype=pl.String)).alias('tier1_error_code'))
        return df.filter(pl.col('tier1_error_code').is_null()), df.filter(pl.col('tier1_error_code').is_not_null())
    finally:
        con.close()
