"""All matching flagged transactions, with global ordering and an untruncated CSV."""
import hashlib
import csv
import io
import pandas as pd
import streamlit as st
from src.dashboard.queries import load_flagged_accounts, load_flagged_page, export_flagged_csv, FLAGGED_SORTS

def render_flagged_explorer(start_date,end_date,basis,namespace,total_flagged):
    st.subheader('All High/Critical transactions',anchor='flagged-transactions')
    st.caption('Browse every flagged transaction in the selected date window. Order by user and card, filter a specific account, or export all matching rows.')
    scope=hashlib.sha256(repr((start_date,end_date,basis,namespace)).encode()).hexdigest()[:12]
    accounts=load_flagged_accounts(start_date,end_date,basis,namespace)
    users=sorted({int(x['user_id']) for x in accounts})
    counts={u:sum(int(x['flagged_transactions']) for x in accounts if int(x['user_id'])==u) for u in users}
    c1,c2,c3=st.columns(3)
    user_id=c1.selectbox('User',[None]+users,key='flagged_user_'+scope,
        format_func=lambda u:'All users' if u is None else f'User {u} — {counts[u]:,} flagged')
    cards=sorted({int(x['card_id']) for x in accounts if x['user_id']==user_id})
    card_id=c2.selectbox('Card index',[None]+cards,disabled=user_id is None,key=f'flagged_card_{scope}_{user_id}',
        format_func=lambda c:'All cards' if c is None else f'Card index {c}')
    risk=c3.selectbox('Risk label',[None,'HIGH_RISK','CRITICAL_RISK'],key='flagged_risk_'+scope,
        format_func=lambda r:r or 'High + Critical')
    s1,s2=st.columns([3,1])
    sort=s1.selectbox('Order all results by',list(FLAGGED_SORTS),key='flagged_sort_'+scope,
        format_func=lambda label: 'Highest simulated CUR' if label == 'Highest CUR proxy' else label,
        help='This ordering applies across all pages. Clicking a table header only sorts the currently displayed page.')
    size=s2.selectbox('Rows per page',[25,50,100,200,500],index=2,key='flagged_size_'+scope)
    args=dict(start_date=start_date,end_date=end_date,basis=basis,namespace=namespace,user_id=user_id,
              card_id=card_id,risk_label=risk,sort=sort,page_size=size)
    first=load_flagged_page(**args)
    fingerprint=hashlib.sha256(repr(args).encode()).hexdigest()[:16]
    page=st.number_input('Page',min_value=1,max_value=first['pages'],value=1,step=1,key='flagged_page_'+fingerprint)
    result=first if page==1 else load_flagged_page(**args,page=int(page))
    n=result['total'];offset=(result['page']-1)*size
    st.caption(f"{n:,} matching / {total_flagged:,} flagged transactions in this window. Showing {offset+1 if n else 0:,}–{min(offset+size,n):,}; page {result['page']} of {result['pages']}.")
    if not result['rows']:
        st.info('No flagged transactions match these filters.');return
    df=pd.DataFrame(result['rows'])
    for field in ['transaction_timestamp','ingestion_timestamp']:df[field]=pd.to_datetime(df[field],utc=True)
    df['cur_ratio']=df['cur_ratio']*100
    df=df[['User','Card','transaction_timestamp','Amount','risk_label','cur_ratio',
           'fico_score','credit_limit','merchant_id','MCC','ingestion_timestamp',
           'transaction_id','source_row_id','source_bronze_key','flag_subprime','flag_high_velocity','is_fraud']]
    st.dataframe(df,width='stretch',hide_index=True,height=430,column_config={
        'User':st.column_config.NumberColumn('User',format='%d'),
        'Card':st.column_config.NumberColumn('Card index',format='%d',help='Index within the user profile; User + Card index identifies a card.'),
        'transaction_timestamp':st.column_config.DatetimeColumn('Transaction time (UTC)',format='YYYY-MM-DD HH:mm:ss'),
        'ingestion_timestamp':st.column_config.DatetimeColumn('Ingested (UTC)',format='YYYY-MM-DD HH:mm:ss'),
        'Amount':st.column_config.NumberColumn('Amount ($)',format='$%.2f'),
        'cur_ratio':st.column_config.NumberColumn('Simulated CUR (%)',format='%.1f',help='Accepted cumulative UTC transaction-month spending / supplied credit limit, shown as a percentage. Assumes full settlement at month-end and no within-month repayments, refunds, interest or fees.'),
        'merchant_id':st.column_config.TextColumn('Merchant ID'),
        'risk_label':st.column_config.TextColumn('Risk'),
        'fico_score':st.column_config.NumberColumn('FICO',format='%d'),
        'credit_limit':st.column_config.NumberColumn('Credit limit ($)',format='$%.2f'),
        'source_bronze_key':st.column_config.TextColumn('Source Bronze'),
    })
    export_args={k:v for k,v in args.items() if k!='page_size'}
    export_key='flagged_csv_'+hashlib.sha256(repr(export_args).encode()).hexdigest()[:16]
    if st.button(f'Prepare CSV — all {n:,} matching transactions',key='prepare_'+export_key):
        with st.spinner('Preparing every matching transaction…'):
            data=export_flagged_csv(**export_args)
            rows=max(0,sum(1 for _ in csv.reader(io.StringIO(data.decode('utf-8-sig'))))-1)
            st.session_state[export_key]={'data':data,'rows':rows}
    if export_key in st.session_state:
        saved=st.session_state[export_key]
        st.caption(f"CSV snapshot: {saved['rows']:,} rows, all pages, current filters and ordering. Prepare again to refresh.")
        st.download_button(f"Download all {saved['rows']:,} matching transactions",saved['data'],
            file_name='finpulse_flagged_transactions.csv',mime='text/csv',key='download_'+export_key)
