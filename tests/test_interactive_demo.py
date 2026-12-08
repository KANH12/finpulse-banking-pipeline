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
    monkeypatch.setattr(handler,'get_s3_client',lambda:client)
    monkeypatch.setattr(bronze,'get_s3_client',lambda:client)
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
