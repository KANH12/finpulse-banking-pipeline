"""Single-writer checkpoint with a resumable pending batch."""
import json
from datetime import datetime, timezone
from src.config.settings import get_settings
from src.config.aws_client import get_s3_client

def fresh_state() -> dict:
    return {"version": 2, "last_source_row": -1, "last_timestamp": None,
            "total_processed": 0, "last_run": None, "pending": None}

def load_state(state_key: str | None = None) -> dict:
    settings = get_settings()
    client = get_s3_client()
    try:
        obj = client.get_object(Bucket=settings.s3_bucket, Key=state_key or settings.s3_state_key)
    except client.exceptions.NoSuchKey:
        return fresh_state()
    state = json.loads(obj["Body"].read())
    if state.get("version") != 2:
        if state.get("total_processed", 0) or state.get("last_timestamp"):
            raise RuntimeError("Legacy timestamp checkpoint: replay into an isolated v2 namespace; see docs/MIGRATION_V2.txt")
        return fresh_state()
    return state

def write_state(state: dict) -> None:
    settings = get_settings()
    get_s3_client().put_object(Bucket=settings.s3_bucket, Key=settings.s3_state_key,
        Body=json.dumps(state, indent=2).encode(), ContentType="application/json")

def stage_batch(state: dict, pending: dict) -> None:
    write_state({**state, "pending": pending})

def mark_dq_complete(result: dict) -> None:
    state = load_state()
    if not state.get("pending"):
        raise RuntimeError("No pending batch to checkpoint")
    stage_batch(state, {**state["pending"], "phase": "DQ_COMPLETE", "pipeline": result})

def commit_batch(bronze_key: str) -> None:
    state = load_state()
    pending = state.get("pending")
    if not pending or pending["bronze_key"] != bronze_key or pending["phase"] != "DQ_COMPLETE":
        raise RuntimeError("Cannot commit an unprocessed or mismatched batch")
    write_state({**state, "last_source_row": pending["last_source_row"],
        "last_timestamp": pending["last_timestamp"],
        "total_processed": state["total_processed"] + pending["rows_ingested"],
        "last_run": datetime.now(timezone.utc).isoformat(), "pending": None})
