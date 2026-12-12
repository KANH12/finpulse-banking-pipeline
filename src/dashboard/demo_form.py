"""Browser input only; all Bronze/DQ/Gold writes happen in the dedicated Lambda."""
import json
import uuid
import os
from datetime import datetime
import boto3
import pandas as pd
import streamlit as st
from botocore.config import Config
from src.config.settings import get_settings
from src.config.aws_client import _aws_credentials
from src.demo.models import DemoRequest, demo_namespace

def invoke_demo(payload):
    settings=get_settings()
    client=boto3.client('lambda',region_name=settings.aws_region,**_aws_credentials(settings),
        config=Config(connect_timeout=10,read_timeout=310,retries={'max_attempts':0}))
    response=client.invoke(FunctionName=os.getenv('DEMO_FUNCTION_NAME','finpulse-interactive-demo'),
        InvocationType='RequestResponse',Payload=json.dumps(payload).encode())
    body=json.loads(response['Payload'].read())
    if response.get('FunctionError'):
        # Backend tracebacks stay in CloudWatch; never expose configuration/credentials.
        raise RuntimeError('Demo processing failed. Retry the same batch or inspect its CloudWatch log.')
    if body.get('status')!='OK':raise RuntimeError('This demo batch is busy. Retry the same batch shortly.')
    return body

def _records(frame):
    return json.loads(frame.to_json(orient='records',date_format='iso'))

def render_demo_form():
    st.info('Interactive synthetic demo: create user/card profiles and transactions, then send a batch to AWS Lambda. Each run has separate Bronze, Silver, Quarantine, Gold and checkpoint data.')
    st.caption('Use synthetic information only. User IDs: 0, 1, 2, ...; times are UTC. Each batch is limited to 200 transactions. A successful submission replaces and deletes your previous successful demo in this session; spending does not carry over. Simulated CUR uses the UTC transaction month and assumes full settlement at its end.')
    with st.expander('Create a demo batch',expanded=True):
        with st.form('interactive_demo_input'):
            st.markdown('**1. User profiles**')
            users=st.data_editor(pd.DataFrame([
                {'user_id':0,'name':'Demo High','fico':750},
                {'user_id':1,'name':'Demo Critical','fico':600}]),num_rows='dynamic',hide_index=True,key='demo_users',
                column_config={'user_id':st.column_config.NumberColumn('User ID',min_value=0,max_value=49,step=1),
                    'fico':st.column_config.NumberColumn('FICO',min_value=300,max_value=850,step=1)})
            st.markdown('**2. Card profiles**')
            st.caption('Credit cards only: card type is fixed to Credit for every new demo batch. User ID + Card index identifies a card within the user profile.')
            cards=st.data_editor(pd.DataFrame([
                {'user_id':0,'card_id':0,'credit_limit':100.},
                {'user_id':1,'card_id':0,'credit_limit':100.}]),num_rows='dynamic',hide_index=True,key='demo_credit_cards',
                column_config={'user_id':st.column_config.NumberColumn('User ID',min_value=0,max_value=49,step=1),
                    'card_id':st.column_config.NumberColumn('Card index',min_value=0,max_value=99,step=1,help='Card index within this user; use the same User ID + Card index in transactions.'),
                    'credit_limit':st.column_config.NumberColumn('Credit limit ($)',min_value=0,max_value=10000000)})
            st.markdown('**3. Transactions**')
            tx=st.data_editor(pd.DataFrame([
                {'user_id':0,'card_id':0,'timestamp':datetime(2024,1,1,10),'amount':20.,'mcc':5411,'merchant':'Demo shop','source_error':''},
                {'user_id':0,'card_id':0,'timestamp':datetime(2024,1,2,10),'amount':70.,'mcc':5411,'merchant':'Demo shop','source_error':''},
                {'user_id':1,'card_id':0,'timestamp':datetime(2024,1,2,11),'amount':90.,'mcc':5411,'merchant':'Demo shop','source_error':''},
                {'user_id':1,'card_id':0,'timestamp':datetime(2024,1,2,12),'amount':-5.,'mcc':5411,'merchant':'Invalid amount example','source_error':''}
            ]),num_rows='dynamic',hide_index=True,key='demo_transactions',
                column_config={'user_id':st.column_config.NumberColumn('User ID',min_value=0,max_value=49,step=1),
                    'card_id':st.column_config.NumberColumn('Card index',min_value=0,max_value=99,step=1,help='Must match the card profile for this user.'),
                    'timestamp':st.column_config.DatetimeColumn('Transaction time (UTC)',format='YYYY-MM-DD HH:mm:ss'),
                    'amount':st.column_config.NumberColumn('Amount ($)',min_value=-10000000,max_value=10000000),
                    'mcc':st.column_config.NumberColumn('MCC',min_value=0,max_value=9999,step=1)})
            st.caption('Negative amounts, future dates and source errors reach DQ and can be quarantined. Missing FICO/limit demonstrates invalid credit profiles. A new submission starts a fresh scenario; transactions in that batch accumulate by user/card/calendar month.')
            submitted=st.form_submit_button('Send batch to Lambda',type='primary')
        if submitted:
            try:
                request=DemoRequest.model_validate({'run_id':uuid.uuid4().hex,'users':_records(users),
                    'replace_run_id':st.session_state.get('interactive_demo_result',{}).get('run_id'),
                    'cards':[{**card,'card_type':'Credit'} for card in _records(cards)],'transactions':_records(tx)})
                st.session_state['demo_pending_request']=request.model_dump(mode='json')
            except ValueError as error:
                st.warning('Check the input: '+str(error))
                submitted=False
        retry=st.button('Retry the last submitted batch',disabled='demo_pending_request' not in st.session_state)
        if submitted or retry:
            with st.spinner('Lambda is writing demo Bronze, checking DQ and building Gold…'):
                try:
                    st.session_state['interactive_demo_result']=invoke_demo(st.session_state['demo_pending_request'])
                    st.success('Batch completed on AWS. Results below show the new batch. The previous successful demo was replaced when present.')
                except Exception:
                    st.error('The demo could not complete. Retry the same batch; check AWS access and CloudWatch if it persists.')
    result=st.session_state.get('interactive_demo_result')
    if result:
        st.caption('Latest successful demo result. New submissions replace this batch after processing succeeds.')
        st.code('Run ID: '+result['run_id']+'\nBronze: '+result['bronze_key'],language=None)
        st.caption(f"Lambda processing time for this run: {result['duration_seconds']:.3f}s (not a benchmark or SLA). Completed: {result['completed_at']}."+
            (' Returned the existing result; no duplicate batch was written.' if result.get('reused') else ''))
        return demo_namespace(result['run_id'])
    st.caption('Submit a batch to display its Pipeline Health and Risk Dashboard.')
    return None
