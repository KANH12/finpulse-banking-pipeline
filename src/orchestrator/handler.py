"""Single-writer, resumable cycle. Commit only after Gold succeeds."""
from src.analytics.handler import handler as analytics_handler
from src.pipeline.handler import handler as pipeline_handler
from src.producer.handler import handler as producer_handler
from src.producer.state_manager import mark_dq_complete, commit_batch
from src.orchestrator.lease import pipeline_lease, LeaseBusy

def handler(event: dict, context) -> dict:
    try:
        with pipeline_lease(context):
            return _run_cycle(event, context)
    except LeaseBusy:
        return {"status": "BUSY", "reason": "Another cycle holds the namespace lease"}


def _run_cycle(event: dict, context) -> dict:
    producer = producer_handler(event or {}, context)
    key = producer.get("bronze_key")
    if not key:
        return {"status": producer.get("status", "EXHAUSTED"), "producer": producer}
    if producer.get("phase") == "DQ_COMPLETE":
        pipeline = producer["pipeline"]
    else:
        pipeline = pipeline_handler({"bronze_key": key}, context)
        if pipeline.get("status") != "OK":
            raise RuntimeError("DQ stage failed; pending batch retained")
        mark_dq_complete(pipeline)
    analytics = analytics_handler({}, context)
    if analytics.get("status") != "OK":
        raise RuntimeError("Analytics stage failed; pending batch retained")
    commit_batch(key)
    return {"status": "OK", "producer": producer, "pipeline": pipeline, "analytics": analytics}
