import importlib
import json
import pytest
from test_v2_integration import lake
from src.demo.models import DemoRequest, demo_namespace
from src.config.settings import get_settings

def payload(run_id='a'*32):
    return {'run_id':run_id,'users':[{'user_id':0,'name':'High','fico':750},{'user_id':1,'name':'Critical','fico':600}],
        'cards':[{'user_id':u,'card_id':0,'credit_limit':100.} for u in [0,1]],
        'transactions':[{'user_id':u,'card_id':0,'timestamp':date,'amount':amount} for u,date,amount in [
            (0,'2024-01-01T10:00:00Z',20.),(0,'2024-01-02T10:00:00Z',70.),
            (1,'2024-01-02T11:00:00Z',90.),(1,'2024-01-02T12:00:00Z',-5.)]]}

@pytest.fixture
def demo(lake,monkeypatch):
    root,settings,client=lake
    handler=importlib.import_module('src.demo.handler')
    bronze=importlib.import_module('src.demo.bronze')
    cleanup=importlib.import_module('src.demo.cleanup')
    monkeypatch.setattr(handler,'get_s3_client',lambda:client)
    monkeypatch.setattr(bronze,'get_s3_client',lambda:client)
    monkeypatch.setattr(cleanup,'get_s3_client',lambda:client)
    def delete_objects(Bucket,Delete):
        for item in Delete['Objects']:
            path=(root/item['Key']).resolve()
            assert path.is_relative_to(root.resolve())
            path.unlink(missing_ok=True)
        return {}
    monkeypatch.setattr(client,'delete_objects',delete_objects,raising=False)
    return root,settings,client,handler

def test_demo_runs_shared_pipeline_without_touching_replay(demo):
    root,settings,client,handler=demo
    original={f.relative_to(root):f.read_bytes() for f in root.rglob('*') if f.is_file()}
    result=handler.handler(payload(),None)
    assert (result['bronze_rows'],result['silver_rows'],result['quarantine_rows'])==(4,3,1)
    ns=result['namespace']
    from src.dashboard import queries
    assert queries.load_pipeline_health(namespace=ns)['reconciliation_gap']==0
    assert queries.load_risk_drivers(namespace=ns)['review_accounts']==2
    assert queries.load_risk_drivers(namespace=ns)['review_queue']==2
    assert {x['risk_label'] for x in queries.load_recent_high_risk(namespace=ns)}=={'HIGH_RISK','CRITICAL_RISK'}
    assert len(queries.load_quarantine_records(namespace=ns))==1
    assert get_settings() is settings
    assert not (root/settings.s3_state_key).exists()
    assert not list((root/'v2').rglob('*.parquet'))
    for name,data in original.items():assert (root/name).read_bytes()==data
    assert (root/ns/'bronze/manual_batch.parquet').exists()

def test_retry_does_not_write_another_bronze_or_add_spend(demo):
    root,settings,client,handler=demo
    result=handler.handler(payload(),None)
    before={f.relative_to(root):f.read_bytes() for f in (root/result['namespace']).rglob('*') if f.is_file() and not f.name.endswith('.lease')}
    again=handler.handler(payload(),None)
    assert again['reused'] and again['silver_rows']==3
    for name,data in before.items():assert (root/name).read_bytes()==data
    changed=payload();changed['transactions'][0]['amount']=30
    with pytest.raises(ValueError,match='another request'):handler.handler(changed,None)

def test_demo_gold_failure_resumes_same_bronze_and_silver(demo,monkeypatch):
    root,settings,client,handler=demo
    real=handler.analytics_handler
    monkeypatch.setattr(handler,'analytics_handler',lambda *args:(_ for _ in ()).throw(OSError('injected Gold failure')))
    with pytest.raises(OSError):handler.handler(payload(),None)
    ns=demo_namespace('a'*32)
    state=json.loads((root/ns/'state/state.json').read_text())
    assert state['pending']['phase']=='DQ_COMPLETE' and state['total_processed']==0
    silver=(root/ns/'silver/manual_batch.parquet').read_bytes()
    monkeypatch.setattr(handler,'analytics_handler',real)
    assert handler.handler(payload(),None)['silver_rows']==3
    assert (root/ns/'silver/manual_batch.parquet').read_bytes()==silver
    assert get_settings() is settings

def test_separate_runs_never_share_spending(demo):
    root,settings,client,handler=demo
    handler.handler(payload(),None)
    other=payload('b'*32);other['transactions']=[other['transactions'][0]]
    result=handler.handler(other,None)
    from src.dashboard import queries
    assert queries.load_risk_drivers(namespace=result['namespace'])['review_queue']==0
    assert result['silver_rows']==1

def test_all_rejected_demo_commits_and_has_empty_gold(demo):
    root,settings,client,handler=demo
    request=payload();request['transactions']=[{**request['transactions'][0],'amount':-2}]
    result=handler.handler(request,None)
    assert result['silver_rows']==0 and result['quarantine_rows']==1
    from src.dashboard import queries
    assert queries.load_pipeline_health(namespace=result['namespace'])['pending_batch'] is None
    assert queries.load_risk_drivers(namespace=result['namespace'])=={}

def test_input_limits_and_namespace_boundaries():
    request=payload();request['run_id']='../v2'
    with pytest.raises(ValueError):DemoRequest.model_validate(request)
    request=payload();request['users'][1]['user_id']=0
    with pytest.raises(ValueError):DemoRequest.model_validate(request)
    request=payload();request['transactions']*=51
    with pytest.raises(ValueError):DemoRequest.model_validate(request)
    request=payload();request['transactions'][0]['amount']=float('nan')
    with pytest.raises(ValueError):DemoRequest.model_validate(request)
    from src.dashboard import queries
    for ns in ['v2/','demo-interactive/../v2/','demo-interactive/'+('a'*32)+'/../']:
        with pytest.raises(ValueError):queries._settings(ns)

def test_successful_new_batch_deletes_old_demo_only(demo):
    root,settings,client,handler=demo
    first=handler.handler(payload(),None)
    other=payload('c'*32);handler.handler(other,None)
    new=payload('b'*32);new['replace_run_id']=first['run_id']
    new['transactions']=[{**new['transactions'][0],'amount':10}]
    result=handler.handler(new,None)
    assert result['previous_demo_deleted'] and result['silver_rows']==1
    remaining=[f for f in (root/first['namespace']).rglob('*') if f.is_file()]
    assert [f.relative_to(root/first['namespace']).as_posix() for f in remaining]==['state/state.json.lease']
    assert json.loads(remaining[0].read_text())['expires_at']==0
    assert (root/demo_namespace('c'*32)/'silver/manual_batch.parquet').exists()
    assert (root/settings.raw_transactions_key).exists()
    assert not (root/settings.s3_state_key).exists()
    from src.dashboard import queries
    assert queries.load_risk_drivers(namespace=result['namespace'])['review_queue']==0
    again=handler.handler(new,None)
    assert again['reused'] and again['previous_demo_deleted']
    with pytest.raises(ValueError,match='replaced and deleted'):handler.handler(payload(),None)
    assert not (root/first['namespace']/'bronze/manual_batch.parquet').exists()

def test_failed_new_batch_keeps_previous_success(demo,monkeypatch):
    root,settings,client,handler=demo
    first=handler.handler(payload(),None)
    before={f.relative_to(root):f.read_bytes() for f in (root/first['namespace']).rglob('*') if f.is_file()}
    new=payload('b'*32);new['replace_run_id']=first['run_id']
    monkeypatch.setattr(handler,'analytics_handler',lambda *args:(_ for _ in ()).throw(OSError('Gold failed')))
    with pytest.raises(OSError):handler.handler(new,None)
    for name,data in before.items():assert (root/name).read_bytes()==data

def test_cleanup_failure_can_resume_without_reprocessing_new_batch(demo,monkeypatch):
    root,settings,client,handler=demo
    first=handler.handler(payload(),None)
    new=payload('b'*32);new['replace_run_id']=first['run_id']
    real=client.delete_objects
    monkeypatch.setattr(client,'delete_objects',lambda **kwargs:{'Errors':[{'Code':'AccessDenied'}]})
    with pytest.raises(RuntimeError,match='cleanup is incomplete'):handler.handler(new,None)
    silver=(root/demo_namespace('b'*32)/'silver/manual_batch.parquet').read_bytes()
    monkeypatch.setattr(client,'delete_objects',real)
    result=handler.handler(new,None)
    assert result['reused'] and result['previous_demo_deleted']
    assert (root/result['namespace']/'silver/manual_batch.parquet').read_bytes()==silver

def test_replacement_cannot_target_main_or_itself():
    request=payload();request['replace_run_id']='../v2'
    with pytest.raises(ValueError):DemoRequest.model_validate(request)
    request['replace_run_id']=request['run_id']
    with pytest.raises(ValueError):DemoRequest.model_validate(request)
