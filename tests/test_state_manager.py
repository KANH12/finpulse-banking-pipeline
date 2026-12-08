import io,json
from types import SimpleNamespace
import pytest
from src.producer import state_manager as sm

class Client:
    class exceptions:
        class NoSuchKey(Exception): pass
    def __init__(self,state=None): self.state=state
    def get_object(self,**kwargs):
        if self.state is None: raise self.exceptions.NoSuchKey()
        return {'Body':io.BytesIO(json.dumps(self.state).encode())}
    def put_object(self,**kwargs): self.state=json.loads(kwargs['Body'])

def client(monkeypatch,state=None):
    c=Client(state)
    monkeypatch.setattr(sm,'get_s3_client',lambda:c)
    monkeypatch.setattr(sm,'get_settings',lambda:SimpleNamespace(s3_bucket='bucket',s3_state_key='v2/state.json'))
    return c

def test_fresh_state(monkeypatch):
    client(monkeypatch)
    assert sm.load_state()==sm.fresh_state()

def test_refuses_nonempty_legacy_checkpoint(monkeypatch):
    client(monkeypatch,{'last_timestamp':'2024-01-01','total_processed':10})
    with pytest.raises(RuntimeError,match='Legacy'): sm.load_state()

def test_stage_does_not_commit_and_commit_requires_dq(monkeypatch):
    c=client(monkeypatch)
    pending={'bronze_key':'bronze/a.parquet','last_source_row':2,'last_timestamp':'2024-01-01','rows_ingested':3,'phase':'INGESTED'}
    sm.stage_batch(sm.fresh_state(),pending)
    assert c.state['last_source_row']==-1
    with pytest.raises(RuntimeError): sm.commit_batch('bronze/a.parquet')
    sm.mark_dq_complete({'status':'OK'})
    sm.commit_batch('bronze/a.parquet')
    assert c.state['pending'] is None
    assert c.state['last_source_row']==2
    assert c.state['total_processed']==3
