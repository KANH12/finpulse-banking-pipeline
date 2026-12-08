"""Real DuckDB/Parquet/JSON pipeline with a local S3 substitute; no AWS calls."""
import importlib
import io
import json
from datetime import datetime, timezone
from pathlib import Path
import duckdb
import polars as pl
import pytest


@pytest.fixture
def lake(monkeypatch, tmp_path):
    from src.config import storage, aws_client, settings
    from src.producer import state_manager
    from src.orchestrator import lease
    producer = importlib.import_module('src.producer.handler')
    pipeline = importlib.import_module('src.pipeline.handler')
    analytics = importlib.import_module('src.analytics.handler')
    from src.pipeline import dq_tier1, dq_tier2
    from src.dashboard import queries
    state = settings.get_settings()
    class Client:
        class exceptions:
            class NoSuchKey(Exception): pass
        def get_object(self, Bucket, Key):
            path = tmp_path / Key
            if not path.exists(): raise self.exceptions.NoSuchKey()
            import hashlib
            data=path.read_bytes()
            return {'Body':io.BytesIO(data),'ETag':'"'+hashlib.md5(data).hexdigest()+'"'}
        def put_object(self, Bucket, Key, Body, **kwargs):
            path = tmp_path / Key
            from botocore.exceptions import ClientError
            import hashlib
            etag='"'+hashlib.md5(path.read_bytes()).hexdigest()+'"' if path.exists() else None
            if (kwargs.get('IfNoneMatch')=='*' and path.exists()) or ('IfMatch' in kwargs and kwargs['IfMatch']!=etag):
                raise ClientError({'Error':{'Code':'PreconditionFailed','Message':'conditional write conflict'}},'PutObject')
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(Body)
            return {'ETag':'"'+hashlib.md5(Body).hexdigest()+'"'}
        def head_object(self, Bucket, Key):
            data = (tmp_path/Key).read_bytes()
            import hashlib
            return {'ETag':hashlib.sha256(data).hexdigest(), 'ContentLength':len(data)}
        def get_paginator(self, name): return self
        def paginate(self, Bucket, Prefix):
            yield {'Contents':[{'Key':str(f.relative_to(tmp_path)).replace('\\','/')} for f in tmp_path.rglob('*') if f.is_file() and str(f.relative_to(tmp_path)).replace('\\','/').startswith(Prefix)]}
    client = Client()
    for module in [aws_client, storage, producer, pipeline, analytics, state_manager, lease]:
        if hasattr(module,'get_s3_client'): monkeypatch.setattr(module,'get_s3_client',lambda:client)
    real_connect = duckdb.connect
    class LocalConnection:
        def __init__(self): self.con=real_connect()
        def execute(self, query, *args, **kwargs):
            return self.con.execute(query.replace(f's3://{state.s3_bucket}/',tmp_path.as_posix()+'/'), *args, **kwargs)
        def register(self,*args,**kwargs): return self.con.register(*args,**kwargs)
        def close(self): self.con.close()
    monkeypatch.setattr(duckdb,'connect',LocalConnection)
    for module in [producer,dq_tier1,dq_tier2,analytics,queries]:
        if hasattr(module,'configure_duckdb_s3'): monkeypatch.setattr(module,'configure_duckdb_s3',lambda c:None)
    queries.st.cache_data.clear()
    (tmp_path/'raw').mkdir()
    pl.DataFrame({'Person':['A','B'],'FICO Score':[600,700]}).write_parquet(tmp_path/state.raw_users_key)
    pl.DataFrame({'User':[0,1],'CARD INDEX':[0,0],'Credit Limit':['$100','$100'],'Card Type':['Credit','Debit']}).write_parquet(tmp_path/state.raw_cards_key)
    dates=[datetime(2024,1,31,10,tzinfo=timezone.utc)]*4+[datetime(2024,2,1,10,tzinfo=timezone.utc)]*5
    raw=pl.DataFrame({'User':[0,0,0,1,0,9,0,0,0],'Card':[0]*9,
        'Amount':[40.,30.,30.,95.,10.,10.,-1.,150.,80.], 'transaction_timestamp':dates,
        'Use Chip':['Chip Transaction']*9,'Merchant Name':[123]*9,'Merchant City':['City']*9,
        'Merchant State':['ST']*9,'MCC':[5411]*9,'errors':[None]*9,'is_fraud':['No']*9})
    raw.write_parquet(tmp_path/state.raw_transactions_key)
    return tmp_path, state, client


def test_full_replay_and_dashboard_reconcile(lake):
    root, settings, client = lake
    orchestrator=importlib.import_module('src.orchestrator.handler')
    from src.producer.state_manager import load_state
    from src.dashboard import queries
    for _ in range(5):
        assert orchestrator.handler({'batch_size_override':2},None)['status']=='OK'
    assert orchestrator.handler({},None)['status']=='EXHAUSTED'
    assert load_state()['total_processed']==9
    assert load_state()['last_source_row']==8
    health=queries.load_pipeline_health()
    assert (health['bronze_total'],health['silver_total'],health['quarantine_total'],health['reconciliation_gap'])==(9,6,3,0)
    rows=queries.load_risk_summary()
    assert sum(r['count'] for r in rows)==5  # 6 accepted minus one Debit
    drivers=queries.load_risk_drivers()
    assert drivers['review_accounts']==1
    assert drivers['review_queue']==2
    accounts=queries.load_credit_review_accounts()
    assert accounts[0]['latest_cur_ratio']==pytest.approx(.9)
    assert accounts[0]['peak_cur_ratio']==pytest.approx(1.)
    assert accounts[0]['risk_label']=='CRITICAL_RISK'
    assert queries.load_error_breakdown()
    assert len(queries.load_quarantine_records())==3
    assert len(queries.load_quarantine_records(filter_error='INVALID_AMOUNT'))==1
    assert queries.load_ingestion_date_bounds('event')[0].isoformat()=='2024-01-31'
    assert len(queries.load_daily_trend(basis='event'))==2
    assert queries.load_mcc_breakdown()[0]['MCC']=='5411'
    assert len(queries.load_recent_high_risk())==2


def test_gold_failure_resumes_without_duplicate_writes(lake, monkeypatch):
    root, settings, client = lake
    orchestrator=importlib.import_module('src.orchestrator.handler')
    from src.producer.state_manager import load_state
    real=orchestrator.analytics_handler
    monkeypatch.setattr(orchestrator,'analytics_handler',lambda *a:(_ for _ in ()).throw(OSError('injected Gold failure')))
    with pytest.raises(OSError): orchestrator.handler({'batch_size_override':2},None)
    assert load_state()['last_source_row']==-1
    assert load_state()['pending']['phase']=='DQ_COMPLETE'
    before=list((root/settings.s3_prefix_silver).glob('*.parquet'))
    monkeypatch.setattr(orchestrator,'analytics_handler',real)
    orchestrator.handler({'batch_size_override':2},None)
    assert load_state()['total_processed']==2
    assert list((root/settings.s3_prefix_silver).glob('*.parquet'))==before


def test_silver_written_but_dq_checkpoint_failed_is_safe_to_retry(lake,monkeypatch):
    root, settings, client=lake
    orchestrator=importlib.import_module('src.orchestrator.handler')
    real=orchestrator.mark_dq_complete
    monkeypatch.setattr(orchestrator,'mark_dq_complete',lambda *a:(_ for _ in ()).throw(OSError('checkpoint failure')))
    with pytest.raises(OSError):orchestrator.handler({'batch_size_override':2},None)
    monkeypatch.setattr(orchestrator,'mark_dq_complete',real)
    orchestrator.handler({'batch_size_override':2},None)
    files=list((root/settings.s3_prefix_silver).glob('*.parquet'))
    assert len(files)==1
    frame=pl.read_parquet(files[0])
    assert frame['cur_ratio'].to_list()==[.4,.7]
    assert frame.height==2


def test_read_failure_is_not_empty_or_zero_balance(lake,monkeypatch):
    from src.pipeline import dq_tier2
    from src.dashboard import queries
    monkeypatch.setattr(dq_tier2,'object_paths',lambda *a:(_ for _ in ()).throw(PermissionError('denied')))
    with pytest.raises(PermissionError):dq_tier2._compute_monthly_balance(None,['0_0'],2024,1)
    monkeypatch.setattr(queries,'object_paths',lambda *a:(_ for _ in ()).throw(PermissionError('denied')))
    with pytest.raises(PermissionError):queries.load_risk_summary()


def test_first_batch_all_quarantined_still_commits(lake):
    root,settings,client=lake
    path=root/settings.raw_transactions_key
    raw=pl.read_parquet(path).with_columns(pl.lit(-1.).alias('Amount'))
    raw.write_parquet(path)
    orchestrator=importlib.import_module('src.orchestrator.handler')
    result=orchestrator.handler({'batch_size_override':9},None)
    assert result['analytics']['gold_rows']==0
    from src.producer.state_manager import load_state
    assert load_state()['total_processed']==9


def test_dashboard_dataset_caches_do_not_mix_portfolios(lake):
    import shutil
    root,settings,client=lake
    orchestrator=importlib.import_module('src.orchestrator.handler')
    orchestrator.handler({'batch_size_override':9},None)
    from src.dashboard import queries
    assert queries.load_risk_drivers()['review_queue']==2
    demo=root/'validation-20261208'
    shutil.copytree(root/'v2',demo)
    for f in (demo/'gold').rglob('fact_transactions.parquet'):
        frame=pl.read_parquet(f).with_columns(
            pl.when(pl.col('card_type')=='Credit').then(pl.lit('NORMAL')).otherwise(pl.col('risk_label')).alias('risk_label'))
        frame.write_parquet(f)
    assert queries.load_risk_drivers(namespace='validation-20261208/')['review_queue']==0
    assert queries.load_risk_drivers()['review_queue']==2
    assert queries.load_pipeline_health(namespace='validation-20261208/')['bronze_total']==9
    with pytest.raises(ValueError):queries.load_risk_summary(namespace='arbitrary/')
