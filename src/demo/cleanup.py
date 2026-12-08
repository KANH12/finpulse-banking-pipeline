"""Replace a completed demo only; replay and other run prefixes are unreachable."""
import json
from src.demo.models import demo_namespace
from src.config.settings import get_settings, settings_scope
from src.config.aws_client import get_s3_client
from src.orchestrator.lease import pipeline_lease

def retired_key(run_id):
    demo_namespace(run_id)  # Validate before constructing any storage path.
    return f'demo-interactive/_retired/{run_id}.json'

def ensure_not_retired(run_id):
    s=get_settings();client=get_s3_client()
    try:client.get_object(Bucket=s.s3_bucket,Key=retired_key(run_id))
    except client.exceptions.NoSuchKey:return
    raise ValueError('This demo was replaced and deleted; use the latest batch')

def delete_previous_demo(old_run_id,new_run_id,context=None):
    old_prefix=demo_namespace(old_run_id)
    demo_namespace(new_run_id)
    if old_run_id==new_run_id:raise ValueError('Cannot delete the current run')
    s=get_settings();client=get_s3_client()
    # Lock the previous run as well so its retry cannot write while being removed.
    with settings_scope(s.model_copy(update={'s3_state_key':old_prefix+'state/state.json'})):
        with pipeline_lease(context):
            client.put_object(Bucket=s.s3_bucket,Key=retired_key(old_run_id),
                Body=json.dumps({'replaced_by':new_run_id}).encode())
            lease_key=old_prefix+'state/state.json.lease'
            keys=[o['Key'] for page in client.get_paginator('list_objects_v2').paginate(Bucket=s.s3_bucket,Prefix=old_prefix)
                  for o in page.get('Contents',[]) if o['Key']!=lease_key]
            assert all(k.startswith(old_prefix) for k in keys)
            for offset in range(0,len(keys),1000):
                response=client.delete_objects(Bucket=s.s3_bucket,
                    Delete={'Objects':[{'Key':k} for k in keys[offset:offset+1000]],'Quiet':True})
                if response.get('Errors'):raise RuntimeError('Previous demo cleanup is incomplete; retry the current batch')
    # Keep the empty lease metadata so its conditional release can finish safely.
    # The tombstone prevents stale retries from resurrecting old transactions.
    # Neither metadata object contains profile or transaction data.
    return len(keys)
