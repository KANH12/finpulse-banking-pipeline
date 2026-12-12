import sys
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import streamlit as st


def _load_cloud_secrets() -> None:
    """Expose Streamlit Community Cloud secrets as environment variables."""
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION", "S3_BUCKET"):
        try:
            value = st.secrets.get(name)
        except FileNotFoundError:
            return
        if value:
            os.environ.setdefault(name, str(value))


_load_cloud_secrets()

import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
import functools
import logging

def data_guard(func):
    @functools.wraps(func)
    def guarded(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception:
            logging.getLogger(__name__).exception("Dashboard data load failed")
            st.error("Unable to load this view. Check storage access, schema and pipeline status; risk status is unavailable.")
    return guarded

from src.dashboard.queries import (
    load_pipeline_health,
    load_error_breakdown,
    load_quarantine_records,
    load_ingestion_date_bounds,
    load_risk_summary,
    load_risk_drivers,
    load_credit_review_accounts,
    load_mcc_breakdown,
    load_daily_trend,
)

st.set_page_config(
    page_title="FinPulse",
    page_icon=None,
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown("""
<style>
/* Typography */
[data-testid="stMetricValue"]  { font-size: 1.85rem; font-weight: 700; letter-spacing: -0.5px; }
[data-testid="stMetricLabel"]  { font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.08em; opacity: 0.55; font-weight: 500; }

/* Metric card background */
div[data-testid="metric-container"] {
    background: var(--secondary-background-color);
    border-radius: 8px;
    padding: 1rem 1.2rem;
    border: 1px solid rgba(128,128,128,0.12);
}

/* Section label */
.label {
    font-size: 0.72rem;
    text-transform: uppercase;
    letter-spacing: 0.09em;
    font-weight: 600;
    opacity: 0.5;
    margin-bottom: 0.6rem;
}

/* Risk badge */
.badge {
    display: inline-block;
    font-size: 0.7rem;
    font-weight: 700;
    letter-spacing: 0.06em;
    padding: 2px 9px;
    border-radius: 4px;
    text-transform: uppercase;
}

/* Tab strip — remove emoji padding issues */
button[data-baseweb="tab"] { font-size: 0.82rem; font-weight: 600; letter-spacing: 0.04em; }

/* Alert banners — strip the left border default streamlit adds */
div[data-testid="stAlert"] { border-radius: 6px; }
</style>
""", unsafe_allow_html=True)

# ── Header ───────────────────────────────────────────────────────────────────
st.markdown(
    "<h2 style='margin-bottom:0;letter-spacing:-0.5px;'>FinPulse</h2>"
    "<p style='opacity:0.45;font-size:0.82rem;margin-top:2px;'>"
    "Banking Risk Observability &nbsp;·&nbsp; AWS Serverless &nbsp;·&nbsp; auto-refresh 60 s</p>",
    unsafe_allow_html=True,
)
st.divider()
st.caption("Synthetic IBM transactions replayed in micro-batches. Event dates describe the historical dataset; ingestion dates describe pipeline activity.")

dataset_options = ["IBM historical replay", "Interactive demo"]
if st.session_state.get("dataset_choice") not in (None, *dataset_options):
    st.session_state["dataset_choice"] = dataset_options[0]
dataset = st.radio("Dataset", dataset_options, horizontal=True, key="dataset_choice")
namespace = None
if dataset == 'Interactive demo':
    from src.dashboard.demo_form import render_demo_form
    namespace = render_demo_form()
    if namespace is None:
        st.stop()

tab_de, tab_biz = st.tabs(["Pipeline Health", "Risk Dashboard"])

RISK_COLORS = {
    "NORMAL":        "#16a34a",
    "SUBPRIME_RISK": "#d97706",
    "HIGH_RISK":     "#ea580c",
    "CRITICAL_RISK": "#dc2626",
}
CHART_BG   = "rgba(0,0,0,0)"
GRID_COLOR = "rgba(128,128,128,0.1)"


def _layout(**kw) -> dict:
    return dict(
        paper_bgcolor=CHART_BG,
        plot_bgcolor=CHART_BG,
        font=dict(size=11, family="system-ui, sans-serif"),
        margin=dict(t=28, b=16, l=4, r=4),
        xaxis=dict(gridcolor=GRID_COLOR, zeroline=False, linecolor=GRID_COLOR),
        yaxis=dict(gridcolor=GRID_COLOR, zeroline=False, linecolor=GRID_COLOR),
        legend=dict(orientation="h", y=-0.22, font_size=11),
        **kw,
    )


def _label(text: str) -> None:
    st.markdown(f'<div class="label">{text}</div>', unsafe_allow_html=True)


# ── PIPELINE HEALTH ──────────────────────────────────────────────────────────
with tab_de:
    @st.fragment(run_every=60)
    @data_guard
    def de_screen():
        health    = load_pipeline_health(namespace=namespace)
        bronze    = health["bronze_total"]
        silver    = health["silver_total"]
        rejected  = health["quarantine_total"]
        gap = health["reconciliation_gap"]
        pass_pct  = health["health_score"]

        # KPI strip
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Bronze — Ingested",  f"{bronze:,}")
        c2.metric("Silver — Passed DQ", f"{silver:,}")
        c3.metric("Quarantine — Rejected", f"{rejected:,}")
        c4.metric("DQ Pass Rate", f"{pass_pct:.1f}%")

        if gap != 0:
            st.warning(f"Reconciliation gap: {gap:+,} records. These are not automatically classified as rejected.")
        last_success = pd.to_datetime(health['last_success'], utc=True).strftime('%Y-%m-%d %H:%M:%S UTC') if health['last_success'] else 'not available'
        st.caption(f"Last successful cycle: {last_success}; pending batch: {health['pending_batch'] or 'none'}")

        # Progress bar
        bar_color = "#16a34a" if pass_pct >= 95 else "#d97706" if pass_pct >= 80 else "#dc2626"
        st.markdown(f"""
        <div style="margin: 0.75rem 0 1.75rem;">
          <div style="background:rgba(128,128,128,0.12);border-radius:3px;height:6px;">
            <div style="width:{pass_pct:.1f}%;background:{bar_color};border-radius:3px;height:6px;"></div>
          </div>
          <div style="font-size:0.7rem;opacity:0.4;margin-top:5px;">{silver:,} records passed &nbsp;/&nbsp; {bronze:,} total ingested</div>
        </div>
        """, unsafe_allow_html=True)

        # Error breakdown + donut
        col_left, col_right = st.columns([1.3, 1])

        with col_left:
            _label("Rejection by Error Type")
            errors = load_error_breakdown(namespace=namespace)
            if errors:
                err_df = pd.DataFrame(errors).sort_values("count", ascending=True)
                fig = px.bar(
                    err_df, x="count", y="error_code",
                    orientation="h",
                    color="error_code",
                    color_discrete_sequence=["#dc2626", "#ea580c", "#d97706", "#6366f1", "#0ea5e9"],
                    text="count",
                )
                fig.update_traces(textposition="outside", textfont_size=10, showlegend=False)
                fig.update_layout(**_layout(height=260, xaxis_title="Records", yaxis_title=""))
                st.plotly_chart(fig, width="stretch")
            else:
                st.caption("No quarantine records in this namespace.")

        with col_right:
            _label("Pass vs Reject")
            if bronze > 0:
                fig2 = go.Figure(go.Pie(
                    labels=["Passed", "Quarantined", "Unreconciled"],
                    values=[silver, rejected, max(gap, 0)],
                    hole=0.68,
                    marker_colors=["#16a34a", "#dc2626", "#d97706"],
                    textinfo="percent",
                    hovertemplate="%{label}: %{value:,}<extra></extra>",
                ))
                fig2.add_annotation(
                    text=f"<b>{pass_pct:.1f}%</b><br><span style='font-size:10px;opacity:0.6'>pass rate</span>",
                    showarrow=False, font_size=16, align="center",
                )
                fig2.update_layout(**_layout(height=260, showlegend=True))
                st.plotly_chart(fig2, width="stretch")

        st.divider()

        # ── Quarantine Viewer ─────────────────────────────────────────────
        _label("Quarantine — Rejected Records")
        st.caption("Read-only view. No reprocessing or remediation.")

        ERROR_META = {
            "SOURCE_TRANSACTION_ERROR": ("#64748b", "Source reports a transaction failure; excluded from accepted spending"),
            "NULL_CRITICAL_FIELD":   ("#dc2626", "Missing required field — User, Card, or Amount is null"),
            "INVALID_AMOUNT":        ("#ea580c", "Amount is zero or negative"),
            "FUTURE_TIMESTAMP":      ("#d97706", "Transaction timestamp is ahead of ingestion time"),
            "DUPLICATE_TRANSACTION": ("#7c3aed", "Record already exists in Gold — dedup check failed"),
            "MISSING_OR_INVALID_CREDIT_PROFILE": ("#64748b", "Credit profile or card type is missing or invalid"),
            "EXCEEDS_CREDIT_LIMIT":  ("#0284c7", "Transaction amount exceeds the card credit limit"),
        }

        # with st.expander("Error Code Reference", expanded=False):
        #     rows = []
        #     for code, (color, desc) in ERROR_META.items():
        #         rows.append(
        #             f"<tr>"
        #             f"<td style='padding:5px 12px 5px 0;'>"
        #             f"<span style='background:{color}18;border:1px solid {color}40;"
        #             f"border-radius:4px;padding:2px 8px;font-size:0.72rem;"
        #             f"font-weight:700;color:{color};font-family:monospace;'>{code}</span></td>"
        #             f"<td style='font-size:0.8rem;opacity:0.75;padding:5px 0;'>{desc}</td>"
        #             f"</tr>"
        #         )
        #     st.markdown(
        #         f"<table style='border-collapse:collapse;width:100%;'>{''.join(rows)}</table>",
        #         unsafe_allow_html=True,
        #     )

        with st.expander("Error Code Reference", expanded=False):
            rows = []
            for code, (color, desc) in ERROR_META.items():
                rows.append(
                    f"<tr>"
                    f"<td style='padding: 8px 16px 8px 4px; width: 28%; vertical-align: middle;'>"
                    f"<span style='background:{color}18;border:1px solid {color}40;"
                    f"border-radius:4px;padding:3px 10px;font-size:0.72rem;"
                    f"font-weight:700;color:{color};font-family:monospace;'>{code}</span></td>"
                    f"<td style='padding: 8px 4px 8px 12px; vertical-align: middle; font-size:0.8rem; opacity:0.75;'>{desc}</td>"
                    f"</tr>"
                )
            st.markdown(
                f"<table style='border-collapse: collapse; width: 100%;'>{''.join(rows)}</table>",
                unsafe_allow_html=True,
            )

        errors = load_error_breakdown(namespace=namespace)
        error_options = ["All"] + [e["error_code"] for e in errors]
        selected = st.selectbox(
            "Filter",
            options=error_options,
            format_func=lambda x: "All error types" if x == "All"
                else f"{x}  —  {next((e['count'] for e in errors if e['error_code']==x), 0):,} records",
            label_visibility="collapsed",
            key=f"q_filter_{namespace or 'ibm'}",
        )

        filter_val = None if selected == "All" else selected
        records = load_quarantine_records(limit=200, filter_error=filter_val, namespace=namespace)

        if records:
            q_df = pd.DataFrame(records)
            q_df["Amount"] = pd.to_numeric(q_df.get("Amount"), errors="coerce")
            q_df["quarantine_time"] = pd.to_datetime(q_df["quarantine_time"], utc=True)
            priority = ["error_code", "error_description", "quarantine_time", "source_batch"]
            rest = [c for c in q_df.columns if c not in priority]
            q_df = q_df[priority + rest]

            st.dataframe(
                q_df,
                width="stretch",
                height=400,
                column_config={
                    "error_code": st.column_config.TextColumn(
                        "Error Code", width="medium",
                        help="DQ rule that rejected this record",
                    ),
                    "error_description": st.column_config.TextColumn(
                        "Reason", width="large",
                        help="Why this record was rejected",
                    ),
                    "quarantine_time": st.column_config.DatetimeColumn("Rejected At (UTC)", format="YYYY-MM-DD HH:mm:ss", width="medium"),
                    "source_batch":    st.column_config.TextColumn("Source Batch", width="medium"),
                    "Amount":          st.column_config.NumberColumn("Amount", format="$%.2f"),
                },
            )
            suffix = f" — filtered by {selected}" if selected != "All" else ""
            st.caption(f"{len(q_df):,} records{suffix}")
        else:
            st.caption("Quarantine is empty.")

    de_screen()


# ── RISK DASHBOARD ───────────────────────────────────────────────────────────
with tab_biz:
    @st.fragment(run_every=60)
    @data_guard
    def biz_screen():
        _label("Risk Analysis Window")
        basis_label = st.radio("Date basis", ["Transaction date", "Ingestion date"], horizontal=True, key="date_basis")
        basis = "event" if basis_label == "Transaction date" else "ingestion"
        st.caption("Credit cards only. Simulated CUR = accepted cumulative spending in the UTC transaction month / supplied credit limit. The model assumes zero opening debt and full settlement at month-end. Actual within-month repayments can make this value higher than actual utilization.")
        with st.expander("Simulated CUR assumptions and limitations", expanded=False):
            st.markdown(
                "Each User/Card starts a UTC calendar month of **transaction time** with zero simulated debt. "
                "Full settlement is assumed at month-end, with no within-month repayments, refunds, interest or fees. "
                "Accepted cumulative monthly spending therefore represents the simulated outstanding balance. "
                "Ingestion time only records when data arrives; changing the display date basis does not change the calculation period."
            )
            st.warning(
                "Customers who actually repay during the month and spend again may receive a higher simulated CUR "
                "than their actual balance-to-limit ratio. This can create review flags even after repayment. "
                "Use observed balance snapshots or payment events to resolve this limitation. "
                "The 85% and FICO 620 cutoffs are project settings, not validated default-prediction thresholds."
            )
        min_ingestion_date, max_ingestion_date = load_ingestion_date_bounds(basis, namespace=namespace)
        start_date = end_date = None
        if min_ingestion_date and max_ingestion_date:
            f1, f2 = st.columns(2)
            start_date = f1.date_input(
                "From date",
                value=min_ingestion_date,
                min_value=min_ingestion_date,
                max_value=max_ingestion_date,
                key=f"risk_{namespace or 'ibm'}_{basis}_start",
            )
            end_date = f2.date_input(
                "To date",
                value=max_ingestion_date,
                min_value=min_ingestion_date,
                max_value=max_ingestion_date,
                key=f"risk_{namespace or 'ibm'}_{basis}_end",
            )
            if start_date > end_date:
                st.warning("The start date must be on or before the end date.")
                return
            st.caption(
                "All risk metrics use the selected date basis. Accounts show their latest event in this window; transaction evidence is ordered by ingestion time."
            )
        else:
            st.caption("No Credit dates are available in the selected date basis.")

        risk_data = load_risk_summary(start_date, end_date, basis, namespace=namespace)
        risk_drivers = load_risk_drivers(start_date, end_date, basis, namespace=namespace)
        risk_map  = {r["risk_label"]: r for r in risk_data} if risk_data else {}

        def _val(label, field, default=0):
            return risk_map.get(label, {}).get(field, default)

        total_txn = sum(_val(l, "count") for l in RISK_COLORS)
        total_amt = sum(_val(l, "total_amount") for l in RISK_COLORS)
        critical  = _val("CRITICAL_RISK", "count")
        high      = _val("HIGH_RISK", "count")
        subprime  = _val("SUBPRIME_RISK", "count")
        normal    = _val("NORMAL", "count")
        review_queue = int(risk_drivers.get("review_queue", critical + high) or 0)
        review_exposure = float(risk_drivers.get("review_exposure", 0) or 0)
        review_rate = review_queue / total_txn * 100 if total_txn else 0

        _label("Portfolio Risk Posture")
        st.caption(
            "A transaction enters the review queue when simulated CUR is above 85%. "
            "It becomes Critical when simulated CUR >85% and FICO is below 620. These are configured review rules."
        )

        # KPI strip: each metric answers a decision question for the risk analyst.
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Credit transactions", f"{total_txn:,}",
                  help="All transactions that passed data-quality checks and reached Gold.")
        c2.metric("Flagged transactions", f"{review_queue:,}",
                  help="High Risk and Critical Risk transactions that should be reviewed first.")
        c3.metric("Flagged value ($)", f"${review_exposure:,.0f}",
                  help="Sum of flagged transaction amounts; not outstanding balance, credit exposure or expected loss.")
        c4.metric("Critical transactions", f"{critical:,}",
                  help="Configured highest-priority cases: simulated CUR above 85% combined with FICO below 620.")
        c5.metric("Review accounts", f"{int(risk_drivers.get('review_accounts', 0)):,}",
                  delta=None,
                  help="Distinct user-card accounts whose latest event in this window is High or Critical.")
        st.caption(f"Flagged share of Credit transactions in this window: {review_rate:.1f}%.")

        # Status banner — plain text, no emoji
        if critical > 0:
            st.error(
                f"{critical:,} CRITICAL RISK transactions — simulated CUR >85% combined with Subprime FICO (<620). "
                f"Review the model assumptions and available balance/payment information."
                f"\n\n[View all {review_queue:,} High/Critical transactions](#flagged-transactions)"
            )
        elif high > 0:
            st.warning(
                f"{high:,} HIGH RISK transactions — simulated CUR exceeds the chosen 85% threshold."
                f"\n\n[View all {review_queue:,} High/Critical transactions](#flagged-transactions)"
            )
        else:
            if total_txn:
                st.success("No High/Critical credit transactions in the selected window.")
            else:
                st.info("No v2 Credit data in this window. Run a v2 replay to populate this view.")

        with st.expander("How to interpret the risk signals", expanded=False):
            guide = pd.DataFrame([
                {
                    "Signal": "High simulated CUR",
                    "Rule": "Simulated CUR > 85%",
                    "What it reflects": "The simulated outstanding balance exceeds 85% of the supplied limit under the monthly settlement assumptions.",
                    "Analyst action": "Review spending history and obtain actual balance/payment information.",
                },
                {
                    "Signal": "Subprime credit profile",
                    "Rule": "FICO < 620",
                    "What it reflects": "A lower creditworthiness indicator; it increases concern but is not a rejection by itself.",
                    "Analyst action": "Use as a supporting signal alongside utilization and transaction context.",
                },
                {
                    "Signal": "Critical risk",
                    "Rule": "Simulated CUR > 85% AND FICO < 620",
                    "What it reflects": "Both configured signals occur together, creating the highest review priority within this simulation.",
                    "Analyst action": "Investigate first; validate customer, merchant, and transaction context.",
                },
                {
                    "Signal": "Batch activity",
                    "Rule": "> 3 transactions per card in a micro-batch",
                    "What it reflects": "Multiple events in a replay batch; not a time-based velocity or fraud signal.",
                    "Analyst action": "Compare with historical customer behavior and merchant pattern.",
                },
            ])
            st.table(guide)

        _label("What Is Driving the Review Queue")
        d1, d2, d3, d4 = st.columns(4)
        d1.metric("Simulated CUR above 85%", f"{int(risk_drivers.get('high_cur_count', 0) or 0):,}",
                  help="Transactions with simulated CUR above 85%. This is the configured High Risk trigger; actual within-month repayments are not modeled.")
        d2.metric("FICO below 620", f"{int(risk_drivers.get('subprime_count', 0) or 0):,}",
                  help="Transactions linked to a subprime customer profile.")
        d3.metric("Both signals", f"{int(risk_drivers.get('dual_factor_count', 0) or 0):,}",
                  help="Dual-factor cases; these form the Critical Risk queue.")
        d4.metric("Batch activity flags", f"{int(risk_drivers.get('velocity_signal_count', 0) or 0):,}",
                  help="More than three transactions for the same card within one micro-batch. Context for investigation.")

        st.divider()

        _label(f"Transaction Volume & Flagged Count — {basis_label}")
        grouping = st.selectbox("Time grouping", ["Auto", "Day", "Week", "Month"],
            key=f"trend_group_{namespace or 'ibm'}_{basis}")
        span = (end_date - start_date).days if start_date and end_date else 0
        granularity = ("month" if span > 730 else "week" if span > 120 else "day") if grouping == "Auto" else grouping.lower()
        st.caption(f"Grouped by {granularity}. Columns = all accepted Credit transactions; red line = High/Critical transactions. Both use the same count axis. First/last periods may be partial under the date filter.")
        trend_data = load_daily_trend(start_date, end_date, basis, namespace=namespace, granularity=granularity)
        if trend_data:
            from src.dashboard.risk_charts import prepare_trend, volume_risk_figure
            trend_df = prepare_trend(trend_data, granularity)
            st.plotly_chart(volume_risk_figure(trend_df, granularity), width="stretch")
            if len(trend_df)==1:
                st.caption("Only one period has data: the red series appears as a point. Choose a finer grouping or a wider window to show a line across periods.")
            with st.expander("Period counts", expanded=False):
                periods = trend_df[["day", "txn_count", "risk_count"]].copy()
                periods["Flagged share (%)"] = (periods["risk_count"] / periods["txn_count"].replace(0, float('nan')) * 100).round(1)
                st.dataframe(periods.rename(columns={"day":"Period start (UTC)","txn_count":"Accepted Credit","risk_count":"High / Critical"}),
                    width="stretch", hide_index=True)
        else:
            st.caption("No accepted Credit transactions in this window.")

        with st.expander("Transaction segment breakdown", expanded=False):
            _label("Risk Segment Distribution")
            st.caption("Transaction labels within this window. Several flagged transactions can belong to the same account; this is not the distribution of current account states.")
            if risk_data:
                risk_df = pd.DataFrame(risk_data)
                fig = px.pie(
                    risk_df, names="risk_label", values="count",
                    color="risk_label",
                    color_discrete_map=RISK_COLORS,
                    hole=0.58,
                )
                fig.update_traces(
                    textinfo="percent+label",
                    textfont_size=11,
                    hovertemplate="<b>%{label}</b><br>%{value:,} transactions  (%{percent})<extra></extra>",
                )
                fig.update_layout(**_layout(height=290, showlegend=False))
                st.plotly_chart(fig, width="stretch")

                # Summary table
                tbl = risk_df[["risk_label", "count", "total_amount"]].copy()
                tbl["Share"]  = (tbl["count"] / total_txn * 100).round(1).astype(str) + "%" if total_txn else "0%"
                tbl["Volume"] = tbl["total_amount"].apply(lambda x: f"${x:,.0f}" if x else "$0")
                tbl = tbl[["risk_label", "count", "Share", "Volume"]].rename(
                    columns={"risk_label": "Segment", "count": "Transactions"}
                )
                # Fit exactly the header plus the returned risk segments; a fixed
                # height leaves an empty phantom row whenever a segment is absent.
                st.dataframe(
                    tbl,
                    width="stretch",
                    hide_index=True,
                    height=38 * (len(tbl) + 1) + 2,
                )

        st.divider()

        col_m1, col_m2 = st.columns(2)

        with col_m1:
            _label("MCC Category — Volume & Avg Simulated CUR")
            st.caption("Colors show average simulated CUR for transactions in each merchant category, under the same monthly settlement assumptions.")
            mcc_data = load_mcc_breakdown(start_date, end_date, basis, namespace=namespace)
            if mcc_data:
                mcc_df = pd.DataFrame(mcc_data).head(15)
                mcc_df["MCC"] = mcc_df["MCC"].astype(str)
                fig = px.bar(
                    mcc_df.sort_values("total_amount", ascending=True),
                    x="total_amount", y="MCC",
                    orientation="h",
                    color="avg_cur",
                    color_continuous_scale=["#16a34a", "#d97706", "#dc2626"],
                    color_continuous_midpoint=0.5,
                    labels={"total_amount": "Total Amount ($)", "avg_cur": "Avg simulated CUR"},
                    text="txn_count",
                )
                fig.update_traces(
                    texttemplate="%{text:,}",
                    textposition="outside",
                    textfont_size=9,
                )
                fig.update_yaxes(type="category")
                fig.update_layout(
                    **_layout(height=380),
                    coloraxis_colorbar=dict(title="Avg simulated CUR", tickformat=".0%", len=0.55, thickness=10),
                )
                st.plotly_chart(fig, width="stretch")

        with col_m2:
            _label("Credit Review Queue — High/Critical Accounts")
            st.caption(
                "One row per user-card account whose latest event by the selected Date basis needs review. Peak simulated CUR is historical within this window; "
                "this is a review queue, not a default decision."
            )
            account_records = load_credit_review_accounts(
                limit=50, start_date=start_date, end_date=end_date, basis=basis, namespace=namespace
            )
            if account_records:
                account_df = pd.DataFrame(account_records)
                account_df["Latest simulated CUR"] = (account_df["latest_cur_ratio"] * 100).round(1).astype(str) + "%"
                account_df["latest_signal_at"] = pd.to_datetime(account_df["latest_signal_at"], utc=True)
                account_df["Peak simulated CUR"] = (
                    account_df["peak_cur_ratio"].astype(float) * 100
                ).round(1).astype(str) + "%"
                account_df = account_df.rename(
                    columns={
                        "user_id": "User ID",
                        "card_index": "Card index",
                        "risk_label": "Risk level",
                        "has_subprime_signal": "Subprime",
                        "flagged_transactions": "Flagged transactions",
                        "latest_signal_at": "Latest signal",
                    }
                )
                show = [
                    "User ID", "Card index", "Risk level", "Latest simulated CUR", "Peak simulated CUR", "Subprime",
                    "Flagged transactions", "Latest signal",
                ]

                st.dataframe(
                    account_df[show],
                    width="stretch",
                    height=380,
                    column_config={
                        "User ID": st.column_config.NumberColumn("User ID", format="%d"),
                        "Card index": st.column_config.NumberColumn("Card index", format="%d", help="Index within the user profile; User ID + Card index identifies a card."),
                        "Risk level": st.column_config.TextColumn("Risk", width="small"),
                        "Peak simulated CUR": st.column_config.TextColumn("Peak simulated CUR", width="small"),
                        "Subprime": st.column_config.CheckboxColumn("Subprime"),
                        "Flagged transactions": st.column_config.NumberColumn("Flagged txns", format="%,d"),
                        "Latest signal": st.column_config.DatetimeColumn("Latest transaction (UTC)" if basis == "event" else "Latest ingestion (UTC)", format="YYYY-MM-DD HH:mm:ss", width="medium"),
                    },
                )
                st.caption(f"{len(account_df):,} account(s), ordered by latest review priority and latest simulated CUR")
            else:
                st.caption("No accounts currently need High/Critical review.")

        st.divider()
        from src.dashboard.flagged_explorer import render_flagged_explorer
        render_flagged_explorer(start_date, end_date, basis, namespace, review_queue)

    biz_screen()
