"""Count comparisons share one Y axis; calendar grouping controls visual density."""
import math
import pandas as pd
import plotly.graph_objects as go

def prepare_trend(records,granularity):
    if granularity not in ('day','week','month'):raise ValueError('Unknown time grouping')
    if not records:return pd.DataFrame(columns=['day','txn_count','risk_count'])
    frame=pd.DataFrame(records).copy()
    frame['day']=pd.to_datetime(frame['day'],utc=True)
    calendar=pd.date_range(frame['day'].min(),frame['day'].max(),freq={'day':'D','week':'W-MON','month':'MS'}[granularity])
    return frame.set_index('day').reindex(calendar).rename_axis('day').reset_index().assign(
        txn_count=lambda x:x['txn_count'].fillna(0).astype(int),
        risk_count=lambda x:x['risk_count'].fillna(0).astype(int))

def volume_risk_figure(frame,granularity):
    fig=go.Figure()
    fig.add_trace(go.Bar(x=frame['day'],y=frame['txn_count'],name='All accepted Credit transactions',
        marker_color='#818cf8',opacity=.5,width={'day':.72,'week':5,'month':20}[granularity]*86400000,
        hovertemplate='Period start: %{x|%Y-%m-%d}<br>Accepted Credit: %{y:,}<extra></extra>'))
    fig.add_trace(go.Scatter(x=frame['day'],y=frame['risk_count'],name='High / Critical transactions',
        mode='lines+markers',line={'color':'#ef4444','width':3},marker={'size':5},
        hovertemplate='Period start: %{x|%Y-%m-%d}<br>High / Critical: %{y:,}<extra></extra>'))
    maximum=max(float(frame['txn_count'].max()),1) if not frame.empty else 1
    fig.update_layout(height=380,paper_bgcolor='rgba(0,0,0,0)',plot_bgcolor='rgba(0,0,0,0)',
        margin={'t':20,'b':55,'l':55,'r':20},hovermode='x unified',
        legend={'orientation':'h','y':-0.2},bargap=.28,
        xaxis={'title':'Period start (UTC)','type':'date','showgrid':False},
        yaxis={'title':'Transactions per '+granularity,'range':[0,maximum*1.15],
               'dtick':max(1,math.ceil(maximum/6)),'tickformat':',d','gridcolor':'rgba(128,128,128,.15)'})
    return fig
