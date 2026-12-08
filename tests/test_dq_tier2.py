from datetime import datetime, timezone
import duckdb
import polars as pl
import pytest
from src.pipeline import dq_tier2

def run(monkeypatch, amounts, dates=None, types=None, limits=None, ficos=None, old=None, users=None, extra=None):
    n=len(amounts)
    users=users or [0]*n
    batch=pl.DataFrame({'User':users,'Card':[0]*n,'Amount':amounts,
        'source_row_id':list(range(n)),
        'transaction_timestamp':dates or [datetime(2024,1,1,tzinfo=timezone.utc)]*n})
    if extra:
        batch=batch.with_columns([pl.Series(name,values) for name,values in extra.items()])
    con=duckdb.connect()
    def dims(connection):
        ids=list(dict.fromkeys(users))
        cards=pl.DataFrame({'User':ids,'CARD INDEX':[0]*len(ids),
            'Credit Limit':limits or ['$100']*len(ids),'Card Type':types or ['Credit']*len(ids)})
        profiles=pl.DataFrame({'user_id':ids,'FICO Score':ficos or [700]*len(ids)},schema_overrides={'FICO Score':pl.Int64})
        connection.register('dim_cards',cards.to_pandas())
        connection.register('dim_users',profiles.to_pandas())
    monkeypatch.setattr(dq_tier2.duckdb,'connect',lambda:con)
    monkeypatch.setattr(dq_tier2,'_setup_duckdb_s3',lambda c:None)
    monkeypatch.setattr(dq_tier2,'_load_dims',dims)
    monkeypatch.setattr(dq_tier2,'_compute_monthly_balance',lambda c,k,y,m,*a:(old or {}).get((y,m),{}).copy())
    return dq_tier2.run_tier2(batch)

def test_cur_accumulates_in_batch(monkeypatch):
    passed,_=run(monkeypatch,[30.,30.],old={(2024,1):{'0_0':40.}})
    assert passed['cur_ratio'].to_list()==[.7,1.]
    assert passed['risk_label'].to_list()==['NORMAL','HIGH_RISK']

def test_calendar_boundary_and_equal_timestamps(monkeypatch):
    passed,_=run(monkeypatch,[30.,30.],dates=[datetime(2023,12,31,23,59,tzinfo=timezone.utc),datetime(2024,1,1,tzinfo=timezone.utc)],old={(2023,12):{'0_0':60.}})
    assert passed['cur_ratio'].to_list()==[.9,.3]

def test_debit_is_not_a_credit_risk(monkeypatch):
    passed,_=run(monkeypatch,[200.],types=['Debit'])
    assert passed['risk_label'].item()=='NOT_APPLICABLE'
    assert passed['cur_ratio'].item() is None
    assert not passed['flag_subprime'].item()

@pytest.mark.parametrize('limit,fico',[(None,700),('$0',700),('$100',None),('$100',999)])
def test_missing_invalid_credit_profile_is_quarantined(monkeypatch,limit,fico):
    passed,failed=run(monkeypatch,[20.],limits=[limit],ficos=[fico])
    assert passed.is_empty()
    assert failed['tier2_error_code'].item()=='MISSING_OR_INVALID_CREDIT_PROFILE'

def test_reject_does_not_inflate_next_cur(monkeypatch):
    passed,failed=run(monkeypatch,[150.,90.],ficos=[600])
    assert failed['tier2_error_code'].item()=='EXCEEDS_CREDIT_LIMIT'
    assert passed['cur_ratio'].item()==.9
    assert passed['risk_label'].item()=='CRITICAL_RISK'


def test_late_nonnull_source_fields_preserve_enriched_schema(monkeypatch):
    passed,_=run(monkeypatch,[1.]*110,extra={'errors':[None]*109+['Insufficient Balance']})
    assert passed.height==110
    assert passed['errors'].item(109)=='Insufficient Balance'
