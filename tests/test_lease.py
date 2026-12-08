import io
import json
import hashlib
from types import SimpleNamespace
import pytest
from botocore.exceptions import ClientError
from src.orchestrator import lease


class Client:
    class exceptions:
        class NoSuchKey(Exception): pass

    def __init__(self): self.data=None; self.fail_acquire=False
    def etag(self): return '"'+hashlib.md5(self.data).hexdigest()+'"'
    def get_object(self,**kwargs):
        if self.data is None:raise self.exceptions.NoSuchKey()
        return {'Body':io.BytesIO(self.data),'ETag':self.etag()}
    def put_object(self,Body,**kwargs):
        if self.fail_acquire or (kwargs.get('IfNoneMatch')=='*' and self.data is not None) or ('IfMatch' in kwargs and (self.data is None or kwargs['IfMatch']!=self.etag())):
            raise ClientError({'Error':{'Code':'PreconditionFailed','Message':'conflict'}},'PutObject')
        self.data=Body
        return {'ETag':self.etag()}


@pytest.fixture
def client(monkeypatch):
    c=Client()
    monkeypatch.setattr(lease,'get_s3_client',lambda:c)
    monkeypatch.setattr(lease,'get_settings',lambda:SimpleNamespace(s3_bucket='bucket',s3_state_key='state.json'))
    return c


def test_second_writer_is_refused_and_lease_is_released(client):
    with lease.pipeline_lease():
        with pytest.raises(lease.LeaseBusy):
            with lease.pipeline_lease():pytest.fail('second writer entered')
    assert json.loads(client.data)['expires_at']==0
    with lease.pipeline_lease():pass


def test_release_occurs_after_failed_cycle(client):
    with pytest.raises(ValueError):
        with lease.pipeline_lease():raise ValueError('injected')
    assert json.loads(client.data)['expires_at']==0


def test_expired_lease_can_be_reclaimed_but_raced_acquire_fails(client):
    client.data=json.dumps({'owner':'stale','expires_at':0}).encode()
    with lease.pipeline_lease():assert json.loads(client.data)['owner']!='stale'
    client.fail_acquire=True
    with pytest.raises(lease.LeaseBusy):
        with lease.pipeline_lease():pass


def test_lambda_expiry_outlives_hard_deadline(client,monkeypatch):
    monkeypatch.setattr(lease.time,'time',lambda:1000.)
    with lease.pipeline_lease(SimpleNamespace(get_remaining_time_in_millis=lambda:300000)):
        assert json.loads(client.data)['expires_at']==1360.
