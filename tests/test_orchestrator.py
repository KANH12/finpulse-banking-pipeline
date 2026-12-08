import importlib
import pytest
from contextlib import nullcontext
o=importlib.import_module('src.orchestrator.handler')

@pytest.fixture(autouse=True)
def unit_lease(monkeypatch):
    monkeypatch.setattr(o,'pipeline_lease',lambda context:nullcontext())

def test_cycle_commits_after_analytics(monkeypatch):
    calls=[]
    monkeypatch.setattr(o,'producer_handler',lambda *a:{'bronze_key':'b'})
    monkeypatch.setattr(o,'pipeline_handler',lambda *a:calls.append('dq') or {'status':'OK'})
    monkeypatch.setattr(o,'mark_dq_complete',lambda *a:calls.append('dq_checkpoint'))
    monkeypatch.setattr(o,'analytics_handler',lambda *a:calls.append('gold') or {'status':'OK'})
    monkeypatch.setattr(o,'commit_batch',lambda *a:calls.append('commit'))
    assert o.handler({},None)['status']=='OK'
    assert calls==['dq','dq_checkpoint','gold','commit']

def test_resume_skips_completed_dq_and_does_not_commit_gold_failure(monkeypatch):
    monkeypatch.setattr(o,'producer_handler',lambda *a:{'bronze_key':'b','phase':'DQ_COMPLETE','pipeline':{'status':'OK'}})
    monkeypatch.setattr(o,'pipeline_handler',lambda *a:pytest.fail('must resume analytics'))
    monkeypatch.setattr(o,'analytics_handler',lambda *a:(_ for _ in ()).throw(OSError('failure')))
    monkeypatch.setattr(o,'commit_batch',lambda *a:pytest.fail('must not commit'))
    with pytest.raises(OSError):o.handler({},None)

def test_exhausted(monkeypatch):
    monkeypatch.setattr(o,'producer_handler',lambda *a:{'status':'EXHAUSTED'})
    monkeypatch.setattr(o,'pipeline_handler',lambda *a:pytest.fail('must stop'))
    assert o.handler({},None)['status']=='EXHAUSTED'

def test_dq_error_status_does_not_run_analytics(monkeypatch):
    monkeypatch.setattr(o,'producer_handler',lambda *a:{'bronze_key':'b'})
    monkeypatch.setattr(o,'pipeline_handler',lambda *a:{'status':'ERROR'})
    monkeypatch.setattr(o,'analytics_handler',lambda *a:pytest.fail('must stop'))
    with pytest.raises(RuntimeError):o.handler({},None)
