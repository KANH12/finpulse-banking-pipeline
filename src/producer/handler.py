import io
import duckdb
import polars as pl
from src.config.settings import get_settings
from src.config.aws_client import configure_duckdb_s3, get_s3_client
from src.config.logger import get_logger
from src.producer.state_manager import load_state, stage_batch
from src.producer.detector import attach_detection_flags

log = get_logger("finpulse.producer")

def _read_next_batch(last_source_row: int, batch_size: int | None = None) -> pl.DataFrame:
    """Physical row cursor on one immutable, timestamp-sorted raw Parquet file.

    Never replace that raw object while a namespace is in use. Equal event
    timestamps remain separate source records, ordered by their physical row.
    """
    settings = get_settings()
    size = batch_size if batch_size is not None else settings.batch_size
    if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
        raise ValueError("batch size must be a positive integer")
    source = f"s3://{settings.s3_bucket}/{settings.raw_transactions_key}".replace("'", "''")
    con = duckdb.connect()
    try:
        configure_duckdb_s3(con)
        return con.execute(f"""
            SELECT * EXCLUDE (file_row_number), file_row_number AS source_row_id
            FROM read_parquet('{source}', file_row_number=true)
            WHERE file_row_number > ? ORDER BY file_row_number LIMIT ?
        """, [last_source_row, size]).pl()
    finally:
        con.close()

def _write_bronze(df: pl.DataFrame, batch_id: str) -> str:
    settings = get_settings()
    key = f"{settings.s3_prefix_bronze}{batch_id}.parquet"
    buffer = io.BytesIO()
    df.write_parquet(buffer, compression="snappy")
    get_s3_client().put_object(Bucket=settings.s3_bucket, Key=key,
        Body=buffer.getvalue(), ContentType="application/octet-stream")
    return key

def handler(event: dict, context) -> dict:
    state = load_state()
    settings = get_settings()
    source = get_s3_client().head_object(Bucket=settings.s3_bucket, Key=settings.raw_transactions_key)
    fingerprint = {"etag": source["ETag"], "size": source["ContentLength"]}
    if state.get("source_fingerprint") and state["source_fingerprint"] != fingerprint:
        raise RuntimeError("Raw transaction object changed; use a new replay namespace")
    state = {**state, "source_fingerprint": fingerprint}
    if state.get("pending"):
        return {"status": "OK", "resumed": True,
                "total_processed": state["total_processed"], **state["pending"]}
    size = (event or {}).get("batch_size_override", get_settings().batch_size)
    batch = _read_next_batch(state["last_source_row"], size)
    if batch.is_empty():
        return {"status": "EXHAUSTED", "total_processed": state["total_processed"]}
    batch = attach_detection_flags(batch)
    first, last = int(batch["source_row_id"].min()), int(batch["source_row_id"].max())
    batch_id = f"batch_{first:012d}_{last:012d}"
    bronze_key = _write_bronze(batch, batch_id)
    timestamp = batch["transaction_timestamp"].max()
    pending = {"batch_id": batch_id, "bronze_key": bronze_key, "phase": "INGESTED",
        "rows_ingested": batch.height, "last_source_row": last,
        "last_timestamp": timestamp.isoformat() if timestamp else None}
    stage_batch(state, pending)
    log.info("Batch staged", extra={"batch_id": batch_id, "rows": batch.height})
    return {"status": "OK", "total_processed": state["total_processed"], **pending}
