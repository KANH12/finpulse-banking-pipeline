from datetime import datetime, timezone
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

class InputModel(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)

class DemoUser(InputModel):
    user_id: int = Field(ge=0, le=49)
    name: str = Field(min_length=1, max_length=80)
    fico: int | None = Field(default=None, ge=300, le=850)

class DemoCard(InputModel):
    user_id: int = Field(ge=0, le=49)
    card_id: int = Field(ge=0, le=99)
    card_type: Literal['Credit', 'Debit', 'Debit (Prepaid)'] = 'Credit'
    credit_limit: float | None = Field(default=None, ge=0, le=10000000)

class DemoTransaction(InputModel):
    user_id: int = Field(ge=0, le=49)
    card_id: int = Field(ge=0, le=99)
    timestamp: datetime
    amount: float = Field(ge=-10000000, le=10000000)
    mcc: int = Field(default=5411, ge=0, le=9999)
    merchant: str = Field(default='Demo merchant', min_length=1, max_length=80)
    source_error: str | None = Field(default=None, max_length=120)

    @field_validator('timestamp')
    @classmethod
    def utc_timestamp(cls, value):
        # The editor explicitly labels dates UTC; naive input uses that convention.
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

class DemoRequest(InputModel):
    run_id: str = Field(pattern=r'^[a-f0-9]{32}$')
    replace_run_id: str | None = Field(default=None, pattern=r'^[a-f0-9]{32}$')
    users: list[DemoUser] = Field(min_length=1, max_length=50)
    cards: list[DemoCard] = Field(min_length=1, max_length=100)
    transactions: list[DemoTransaction] = Field(min_length=1, max_length=200)

    @model_validator(mode='after')
    def unique_profiles(self):
        if self.replace_run_id == self.run_id:
            raise ValueError('The replacement must use a new run ID')
        ids=[u.user_id for u in self.users]
        if sorted(ids) != list(range(len(ids))):
            raise ValueError('User IDs must be unique and consecutive: 0, 1, 2, ...')
        pairs=[(c.user_id,c.card_id) for c in self.cards]
        if len(pairs)!=len(set(pairs)):
            raise ValueError('Each user/card profile must be unique')
        if any(c.user_id not in ids for c in self.cards):
            raise ValueError('Card profiles must reference an existing user')
        # Missing transaction profiles deliberately reach Tier 2 for DQ demonstrations.
        return self

def demo_namespace(run_id: str) -> str:
    import re
    if not re.fullmatch(r'[a-f0-9]{32}',run_id):
        raise ValueError('Invalid demo run ID')
    return f'demo-interactive/{run_id}/'
