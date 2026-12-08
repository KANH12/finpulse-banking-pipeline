"""Dedicated Lambda entry point: input -> demo Bronze -> shared DQ -> shared Gold."""
import io
import json
import time
from datetime import datetime, timezone
import polars as pl
from botocore.exceptions import ClientError
from src.demo.models import DemoRequest, demo_namespace
from src.demo.bronze import write_demo_bronze
from src.demo.cleanup import ensure_not_retired, delete_previous_demo
from src.config.settings import get_settings, settings_scope
from src.config.aws_client import get_s3_client
from src.orchestrator.lease import pipeline_lease, LeaseBusy
from src.producer.state_manager import load_state, stage_batch, mark_dq_complete, commit_batch
from src.pipeline.handler import handler as pipeline_handler
from src.analytics.handler import handler as analytics_handler

def _put_frame(key,frame):
    buf=io.BytesIO();frame.write_parquet(buf)
    s=get_settings();get_s3_client().put_object(Bucket=s.s3_bucket,Key=key,Body=buf.getvalue())

def _read_json(key):
    s=get_settings()
    try:return json.loads(get_s3_client().get_object(Bucket=s.s3_bucket,Key=key)['Body'].read())
    except get_s3_client().exceptions.NoSuchKey:return None

def _run(request,context):
    start=time.perf_counter();s=get_settings();client=get_s3_client()
    ensure_not_retired(request.run_id)
    payload=request.model_dump(mode='json')
    request_key=s.s3_prefix_state+'request.json'
    saved=_read_json(request_key)
    if saved is not None:
        saved=DemoRequest.model_validate(saved).model_dump(mode='json')
    if saved is not None and saved!=payload:
        raise ValueError('This run ID already belongs to another request; create a new run')
    result_key=s.s3_prefix_state+'result.json'
    done=_read_json(result_key)
    if done is not None:return {**done,'reused':True}
    if saved is None:
        client.put_object(Bucket=s.s3_bucket,Key=request_key,Body=json.dumps(payload).encode(),IfNoneMatch='*')
    state=load_state()
    if state['total_processed']==0 and not state.get('pending'):
        users=sorted(request.users,key=lambda u:u.user_id)
        _put_frame(s.raw_users_key,pl.DataFrame({'Person':[u.name for u in users],'FICO Score':[u.fico for u in users]},schema={'Person':pl.String,'FICO Score':pl.Int64}))
        _put_frame(s.raw_cards_key,pl.DataFrame({'User':[c.user_id for c in request.cards],
            'CARD INDEX':[c.card_id for c in request.cards],
            'Credit Limit':[str(c.credit_limit) if c.credit_limit is not None else None for c in request.cards],
            'Card Type':[c.card_type for c in request.cards]},schema={'User':pl.Int64,'CARD INDEX':pl.Int64,'Credit Limit':pl.String,'Card Type':pl.String}))
        bronze_key=write_demo_bronze(request)
        stage_batch(state,{'batch_id':'manual_batch','bronze_key':bronze_key,'phase':'INGESTED',
            'rows_ingested':len(request.transactions),'last_source_row':len(request.transactions)-1,
            'last_timestamp':max(t.timestamp for t in request.transactions).isoformat()})
        state=load_state()
    if state.get('pending'):
        pending=state['pending'];bronze_key=pending['bronze_key']
        if pending['phase']!='DQ_COMPLETE':
            pipeline=pipeline_handler({'bronze_key':bronze_key},context)
            if pipeline.get('status')!='OK':raise RuntimeError('Demo DQ did not complete')
            mark_dq_complete(pipeline)
        analytics=analytics_handler({},context)
        if analytics.get('status')!='OK':raise RuntimeError('Demo Gold did not complete')
        commit_batch(bronze_key)
    # Rebuild the summary from persisted outputs, including after a lost response.
    from src.config.storage import object_paths
    silver=object_paths(s.s3_prefix_silver,'.parquet')
    accepted=0
    for path in silver:
        key=path.split('/',3)[3]
        accepted+=pl.read_parquet(io.BytesIO(client.get_object(Bucket=s.s3_bucket,Key=key)['Body'].read())).height
    result={'status':'OK','run_id':request.run_id,'namespace':demo_namespace(request.run_id),
            'bronze_key':s.s3_prefix_bronze+'manual_batch.parquet','bronze_rows':len(request.transactions),
            'silver_rows':accepted,'quarantine_rows':len(request.transactions)-accepted,
            'duration_seconds':round(time.perf_counter()-start,3),
            'completed_at':datetime.now(timezone.utc).isoformat(),'reused':False}
    client.put_object(Bucket=s.s3_bucket,Key=result_key,Body=json.dumps(result).encode())
    return result

def handler(event,context):
    request=DemoRequest.model_validate(event)
    ns=demo_namespace(request.run_id)
    base=get_settings()
    scoped=base.model_copy(update={**{'s3_prefix_'+layer:ns+layer+'/' for layer in ['bronze','silver','gold','quarantine','state']},
        's3_state_key':ns+'state/state.json','raw_users_key':ns+'profiles/users.parquet',
        'raw_cards_key':ns+'profiles/cards.parquet'})
    with settings_scope(scoped):
        try:
            with pipeline_lease(context):
                result=_run(request,context)
                if request.replace_run_id:
                    delete_previous_demo(request.replace_run_id,request.run_id,context)
                    result={**result,'replaced_run_id':request.replace_run_id,'previous_demo_deleted':True}
                    get_s3_client().put_object(Bucket=scoped.s3_bucket,Key=scoped.s3_prefix_state+'result.json',Body=json.dumps(result).encode())
                return result
        except LeaseBusy:return {'status':'BUSY','run_id':request.run_id}
