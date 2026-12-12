import importlib
import io
from datetime import datetime,timedelta,timezone,date
import pandas as pd
import polars as pl
import pytest
from test_v2_integration import lake

@pytest.fixture
def flagged_lake(lake):
    root,settings,client=lake
    raw=pl.read_parquet(root/settings.raw_transactions_key)
    seed=raw.row(0,named=True)
    rows=[{**seed,'User':i%2,'Card':0,'Amount':90.,
        'transaction_timestamp':datetime(2024,1,1,tzinfo=timezone.utc)+timedelta(hours=i)} for i in range(62)]
    pl.DataFrame(rows,schema=raw.schema).write_parquet(root/settings.raw_transactions_key)
    pl.DataFrame({'User':[0,1],'CARD INDEX':[0,0],'Credit Limit':['$100','$100'],
        'Card Type':['Credit','Credit']}).write_parquet(root/settings.raw_cards_key)
    importlib.import_module('src.orchestrator.handler').handler({'batch_size_override':100},None)
    from src.dashboard import queries
    return queries

def test_every_flagged_transaction_is_accessible_across_pages(flagged_lake):
    q=flagged_lake
    pages=[q.load_flagged_page(page=p,page_size=25) for p in [1,2,3]]
    assert all(x['total']==62 and x['pages']==3 for x in pages)
    rows=[r for page in pages for r in page['rows']]
    assert len(rows)==62 and len({r['transaction_id'] for r in rows})==62
    assert [r['User'] for r in rows]==[0]*31+[1]*31
    assert q.load_flagged_page(page=999,page_size=25)['page']==3
    assert sum(x['flagged_transactions'] for x in q.load_flagged_accounts())==62
    assert q.load_risk_drivers()['review_queue']==62

def test_user_risk_filters_and_full_csv_use_same_population(flagged_lake):
    q=flagged_lake
    args=dict(user_id=1,card_id=0,risk_label='HIGH_RISK')
    page=q.load_flagged_page(**args,page_size=25)
    assert page['total']==31 and len(page['rows'])==25
    exported=pd.read_csv(io.BytesIO(q.export_flagged_csv(**args)))
    assert len(exported)==31 and exported['transaction_id'].nunique()==31
    assert set(exported['User'])=={1} and set(exported['risk_label'])=={'HIGH_RISK'}
    assert q.load_flagged_page(user_id=1,risk_label='CRITICAL_RISK')['total']==0
    window=dict(start_date=date(2024,1,1),end_date=date(2024,1,1),basis='event')
    assert q.load_flagged_page(**window)['total']==24
    assert len(pd.read_csv(io.BytesIO(q.export_flagged_csv(**window))))==24
    ordered=q.load_flagged_page(sort='Highest CUR proxy')['rows']
    assert [r['cur_ratio'] for r in ordered]==sorted([r['cur_ratio'] for r in ordered],reverse=True)

def test_calendar_grouping_preserves_counts(flagged_lake):
    q=flagged_lake
    daily=q.load_daily_trend(basis='event')
    weekly=q.load_daily_trend(basis='event',granularity='week')
    monthly=q.load_daily_trend(basis='event',granularity='month')
    assert len(daily)==3 and len(weekly)==len(monthly)==1
    for rows in [daily,weekly,monthly]:
        assert sum(x['txn_count'] for x in rows)==62
        assert sum(x['risk_count'] for x in rows)==62

def test_query_controls_reject_untrusted_sort_and_filter_values(flagged_lake):
    q=flagged_lake
    for args in [dict(sort='User; DROP TABLE x'),dict(user_id='0 OR 1=1'),dict(page=0),dict(page_size=1),dict(risk_label='NORMAL')]:
        with pytest.raises(ValueError):q.load_flagged_page(**args)
    with pytest.raises(ValueError):q.load_daily_trend(granularity='year; DROP')

def test_combo_chart_uses_one_count_axis_and_fills_calendar_gaps():
    from src.dashboard.risk_charts import prepare_trend,volume_risk_figure
    frame=prepare_trend([{'day':'2024-01-01','txn_count':5,'risk_count':2},
        {'day':'2024-01-03','txn_count':4,'risk_count':1}],'day')
    assert frame['txn_count'].to_list()==[5,0,4]
    assert frame['risk_count'].to_list()==[2,0,1]
    fig=volume_risk_figure(frame,'day')
    assert [t.type for t in fig.data]==['bar','scatter']
    assert fig.data[1].mode=='lines+markers'
    assert fig.data[0].yaxis==fig.data[1].yaxis
    assert 'yaxis2' not in fig.to_plotly_json()['layout']


def test_account_queue_and_kpi_follow_selected_date_basis(lake):
    root, settings, client = lake
    importlib.import_module('src.orchestrator.handler').handler({'batch_size_override':100},None)
    from src.dashboard import queries
    path=next((root/settings.s3_prefix_gold).rglob('fact_transactions.parquet'))
    seed=pl.read_parquet(path).row(0,named=True)
    # An older transaction arrives later: ingestion order differs from event order.
    early=datetime(2024,1,1,tzinfo=timezone.utc)
    late=early+timedelta(days=1)
    arrival=datetime(2026,12,12,tzinfo=timezone.utc)
    rows=[{**seed,'User':0,'Card':0,'transaction_timestamp':early,
           'ingestion_timestamp':arrival+timedelta(hours=1),'source_row_id':1,
           'risk_label':'NORMAL','cur_ratio':.2},
          {**seed,'User':0,'Card':0,'transaction_timestamp':late,
           'ingestion_timestamp':arrival,'source_row_id':2,
           'risk_label':'CRITICAL_RISK','cur_ratio':.9}]
    # Keep a single fact file so other account/month rows cannot affect this scenario.
    for other in (root/settings.s3_prefix_gold).rglob('fact_transactions.parquet'):
        if other!=path: other.unlink()
    pl.DataFrame(rows).write_parquet(path)
    queries.st.cache_data.clear()
    events=queries.load_credit_review_accounts(basis='event')
    assert len(events)==1
    assert events[0]['latest_signal_at']==late
    assert queries.load_risk_drivers(basis='event')['review_accounts']==1
    assert queries.load_credit_review_accounts(basis='ingestion')==[]
    assert queries.load_risk_drivers(basis='ingestion')['review_accounts']==0
    # When both records need review, the displayed timestamp follows the same basis.
    rows[0]['risk_label']='HIGH_RISK'
    pl.DataFrame(rows).write_parquet(path)
    queries.st.cache_data.clear()
    ingested=queries.load_credit_review_accounts(basis='ingestion')
    assert ingested[0]['latest_signal_at']==arrival+timedelta(hours=1)
    assert ingested[0]['latest_transaction_at']==early
