from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field
from functools import lru_cache
from contextvars import ContextVar
from contextlib import contextmanager


class Settings(BaseSettings):
    # AWS
    aws_access_key_id: str = Field(...)
    aws_secret_access_key: str = Field(...)
    aws_session_token: str | None = Field(default=None)
    aws_region: str = Field(default="ap-southeast-1")

    # S3 bucket
    s3_bucket: str = Field(default="finpulse-lake")

    # S3 prefixes
    s3_prefix_raw: str = "raw/"
    s3_prefix_bronze: str = "v2/bronze/"
    s3_prefix_silver: str = "v2/silver/"
    s3_prefix_gold: str = "v2/gold/"
    s3_prefix_quarantine: str = "v2/quarantine/"
    s3_prefix_state: str = "v2/state/"
    s3_state_key: str = "v2/state/state.json"

    # Ingestion
    batch_size: int = Field(default=50, gt=0)
    raw_transactions_key: str = "raw/transactions.parquet"
    raw_users_key: str = "raw/users.parquet"
    raw_cards_key: str = "raw/cards.parquet"

    # EventBridge
    eventbridge_rule_name: str = Field(
        default="finpulse-ingestion-trigger"
    )

    # DQ thresholds — Tier 2 Business Logic
    cur_high_risk_threshold: float = 0.85          # Operational threshold selected for this prototype
    fico_subprime_cutoff: int = 620                # Profile segmentation; not a default predictor
    velocity_max_txn_per_window: int = 3           # More than this per card in a micro-batch

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


@lru_cache(maxsize=1)
def _default_settings() -> Settings:
    return Settings()

_scoped_settings = ContextVar('finpulse_settings', default=None)

def get_settings() -> Settings:
    scoped = _scoped_settings.get()
    return scoped if scoped is not None else _default_settings()

# Keep the existing cache reset API for CLI callers and tests.
get_settings.cache_clear = _default_settings.cache_clear

@contextmanager
def settings_scope(settings: Settings):
    """Isolate a demo invocation without changing process environment or replay settings."""
    token = _scoped_settings.set(settings)
    try:
        yield
    finally:
        _scoped_settings.reset(token)
