import importlib
from datetime import datetime,timezone
from types import SimpleNamespace
import duckdb
import polars as pl
import pytest
from src.producer.state_manager import fresh_state
p=importlib.import_module('src.producer.handler')

def test_cursor_reads_equal_timestamp_rows_without_gaps(monkeypatch,tmp_path):
    path=tmp_path/'raw.parquet'
    pl.DataFrame({'transaction_timestamp':[datetime(2024,1,1,tzinfo=timezone.utc)]*3,'User':[0,1,2]}).write_parquet(path)
    real_connect=duckdb.connect
    class Local:
        def __init__(self): self.con=real_connect()
        def execute(self,q,args): return self.con.execute(q.replace('s3://bucket/raw.parquet',path.as_posix()),args)
        def close(self): self.con.close()
    monkeypatch.setattr(p,'get_settings',lambda:SimpleNamespace(s3_bucket='bucket',raw_transactions_key='raw.parquet',batch_size=2))
    monkeypatch.setattr(p,'configure_duckdb_s3',lambda c:None)
    monkeypatch.setattr(p.duckdb,'connect',Local)
    a=p._read_next_batch(-1,2)
    b=p._read_next_batch(int(a['source_row_id'].max()),2)
    assert a['source_row_id'].to_list()+b['source_row_id'].to_list()==[0,1,2]

def test_pending_batch_resumes_without_read(monkeypatch):
    pending={'bronze_key':'b','phase':'INGESTED'}
    monkeypatch.setattr(p,'load_state',lambda:{**fresh_state(),'pending':pending})
    monkeypatch.setattr(p,'get_s3_client',lambda:SimpleNamespace(head_object=lambda **kw:{'ETag':'x','ContentLength':1}))
    monkeypatch.setattr(p,'_read_next_batch',lambda *a:pytest.fail('must resume'))
    assert p.handler({},None)['resumed']

def test_changed_raw_refused(monkeypatch):
    monkeypatch.setattr(p,'load_state',lambda:{**fresh_state(),'source_fingerprint':{'etag':'old','size':1}})
    monkeypatch.setattr(p,'get_s3_client',lambda:SimpleNamespace(head_object=lambda **kw:{'ETag':'new','ContentLength':1}))
    with pytest.raises(RuntimeError,match='changed'):p.handler({},None)
