# FinPulse — Card Data Quality & Credit Review Prototype

Live dashboard: https://finpulse-banking-pipeline-v01.streamlit.app/
AWS validation snapshot: docs/DEPLOYMENT_V2_20261208.txt.
Five-minute presentation guide: docs/DEMO_SCRIPT_V2.txt.

FinPulse replays one immutable, timestamp-sorted synthetic Parquet file in small
batches. One Lambda orchestrates Producer -> DQ -> Analytics; Streamlit/DuckDB
expose reconciliation and rule-based Credit-card review signals.

This educational prototype does not predict default, authorize real payments, or
calculate an actual outstanding balance. Historical DOCX/PPTX drafts have not
been rewritten; use docs/REPORT_SCOPE_V2.txt to reconcile their stronger claims.

## Credit rules

- All card types are ingested. Only Credit receives credit rules. Debit and
  Debit (Prepaid) get NOT_APPLICABLE, null proxy, no credit risk flags.
- CUR proxy = accepted positive spending for the same User/Card/calendar month,
  including earlier accepted events in the batch, divided by limit. Months use UTC.
  No payments, opening balance, carried debt or actual statement cycle is modeled.
- High: proxy >85%; Subprime: FICO <620; Critical: both. The 85% threshold is a
  chosen prototype setting, not a legal standard or calibrated default threshold.
- Missing/invalid Credit limit/FICO, missing matches or unknown card type go to
  Quarantine with MISSING_OR_INVALID_CREDIT_PROFILE, never NORMAL.
- A single Credit amount above limit is excluded from analysis by prototype policy.
  This does not decline an actual payment. Rejected events do not increase spend.
- Nonpositive/nonfinite amounts are outside this positive-spend prototype. Negative
  amounts are not universally banking errors; refunds/reversals need a separate model.
- Source fraud labels and batch activity are not credit decision inputs.

## Architecture and recovery

```text
Immutable S3 raw Parquet
  -> Scheduler -> one Lambda: Producer -> DQ -> Analytics
                  |              |              |
               v2/bronze     v2/silver        v2/gold
                                  +-> v2/quarantine
                    v2/state/state.json
                              |
                      DuckDB + Streamlit
```

The cursor is physical source_row_id, not a strict timestamp predicate. Equal
timestamps cannot skip rows. The transaction object's ETag/size are checkpointed;
replacement is refused. Keep transaction/user/card raw files immutable. Customer
identity is the physical row of raw users, matching the dataset's positional IDs.
Source-row identity detects replay delivery duplicates; it is not an unavailable
upstream payment ID and does not conflate legitimate same-time/same-amount events.

State retains a pending batch. Bronze stages it without advancing the committed
cursor. DQ uses deterministic output names and records DQ_COMPLETE. Gold failure
resumes Analytics; commit happens only after success. If DQ checkpoint fails after
Silver, retry excludes that batch's own output from history, then replaces the same
objects. Balance and dedup history read accepted Silver, including unmaterialised
batches. Permission/schema/read failures propagate; only verified empty prefixes
are treated as empty. Connections are closed and structured logs retain metadata.

Every orchestrated cycle acquires an S3 conditional-write lease. A concurrent
cycle returns BUSY before reading or writing a batch. Lambda leases expire 60
seconds after the invocation's remaining hard deadline; local runs use a one-hour
lease and must finish within that bound. Do not bypass the orchestrator or run an
unbounded external writer against the namespace. The deployment helper also tries
reserved concurrency=1; small account quotas can refuse it, so the lease remains
the primary overlap control. This is not a universal exactly-once guarantee.

Gold deliberately rebuilds all accepted Silver each cycle into monthly partitions
and dimension extracts. It is not incremental aggregation or an atomic snapshot.
Benchmark before a full-dataset replay. Downstream failures can expose partial
Gold temporarily while the pending batch remains available for retry.

## Data quality and dashboard

Tier 1: null User/Card/Amount/timestamp, nonpositive/nonfinite amount, future time,
nonempty source-reported transaction errors, and duplicate source identity within
batch or accepted Silver. Source-reported failed transactions never increase the
accepted-spending proxy. Tier 2: Credit
profile validity and single Credit transaction above limit. Quarantine preserves
record, rejection reason and Bronze source key.

Batch activity groups User/Card, counts events in a replay batch, and is not a
rolling-time velocity/fraud detector.

Pipeline Health counts actual Bronze, Silver and Quarantine. It shows the signed
reconciliation gap, pending batch and last successful cycle. A gap is not called
rejected. Live writes can temporarily cause a gap; inspect pending state.

Risk Dashboard reads only Credit facts with rule_version=credit-proxy-v2. It
separates flagged transaction count/value and account count. Account priority uses
the latest event in the selected window, by event time/source row, with historical
peak shown separately. Latest observed event is not actual current account balance.
Filters support event or ingestion dates. Failed reads show unavailable status,
not a green no-risk result. Timestamps are UTC; MCC is categorical.
The dataset selector separates the IBM historical replay from an explicitly
labelled 10-record controlled fixture. Namespace-aware cache keys and independent
date widgets prevent the two datasets from mixing during a presentation.

## Setup, tests and deployment

Local tests use Python 3.11; the Lambda image uses Python 3.12 on Amazon Linux 2023
to support the pinned native wheels. Dashboard shares the direct dependency pins.
Native imports and S3 processing are checked in an isolated validation function
before promotion. The image bundles httpfs instead of downloading it on cold start.

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
# Configure .env using .env.example; do not commit credentials.
.venv\Scripts\python -m pytest -q
.venv\Scripts\python run_pipeline.py
.venv\Scripts\python simulate_stream.py --batch-size 20 --max-batches 5
.venv\Scripts\python -m streamlit run src/dashboard/app.py
```

Tests use no AWS. Integration tests use local S3 substitutes with real DuckDB,
Parquet and JSON, including equal-time rows, month boundaries, reconciliation and
injected failures. New raw setup only: python scripts/setup_raw.py. Conditional
writes prevent accidental raw/state overwrite. Do not rerun setup for existing raw.

Defaults isolate processed data under v2/ and state at v2/state/state.json, leaving
raw/ and legacy processed data unchanged. Read docs/MIGRATION_V2.txt before cloud
execution. Populated legacy timestamp checkpoints are refused if selected manually.
Use the same orchestrator locally and in Lambda. --gold-every was removed because
each committed cycle must finish Analytics. The default 10 rows/two hours schedule
is a low-cost demonstration cadence, not a real-time SLA or throughput claim.

## Interactive transaction demo

Choose **Interactive demo** to edit user profiles, card limits and a batch of up
to 200 synthetic transactions. The dashboard invokes the dedicated
`finpulse-interactive-demo` Lambda. Its separate `src/demo/bronze.py` writer stores
Bronze under `demo-interactive/<run-id>/`; shared DQ and Analytics build the
remaining layers in that same isolated run. Replay raw data, cursor and schedule
are independent. Retry reuses the submitted run instead of adding its spend twice.

See [the demo flow and deployment notes](docs/INTERACTIVE_DEMO.txt). Deploy the
dedicated function with `python scripts/deploy_demo.py --image-uri <ECR-image-uri>`.
Each successful submission replaces and deletes the previous successful demo in
that browser session. Processing failures preserve the previous result. Include
several transactions in one batch to demonstrate cumulative monthly spending;
new submissions do not carry over earlier spending.

## Dataset and references

IBM synthetic data: https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions

myFICO utilization and Amounts Owed:
https://www.myfico.com/credit-education/credit-scores/amount-of-debt

CFPB statistics motivate investigating utilization but do not validate this proxy.
BCBS principles motivate monitoring, not certification of this implementation.

Author: Le Nguyen Bao Khang — https://github.com/KANH12
