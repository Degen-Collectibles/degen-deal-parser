"""Additive loyalty tables; no customer contact fields or floating point money."""
from datetime import datetime, timedelta, timezone
from typing import Optional
from sqlalchemy import BigInteger, CheckConstraint, Column, Text, UniqueConstraint
from sqlmodel import Field, SQLModel


def now_utc():
    # SQLModel's existing DB convention is UTC-naive storage.
    return datetime.now(timezone.utc).replace(tzinfo=None)


class LoyaltyAccount(SQLModel, table=True):
    __tablename__ = 'loyalty_account'
    __table_args__ = (UniqueConstraint('shop','customer_id',name='uq_loyalty_account_identity'),)
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255,index=True)
    customer_id: str = Field(max_length=100,index=True)
    identity_hold: bool = False
    created_at: datetime = Field(default_factory=now_utc)


class LoyaltyEntitlement(SQLModel, table=True):
    __tablename__ = 'loyalty_entitlement'
    __table_args__ = (
        UniqueConstraint('shop','order_id',name='uq_loyalty_entitlement_order'),
        CheckConstraint('posted_points >= 0 AND posted_points = CAST(posted_points AS BIGINT)',name='ck_loyalty_posted_whole'),
        CheckConstraint('candidate_points >= 0 AND candidate_points = CAST(candidate_points AS BIGINT)',name='ck_loyalty_candidate_whole'),
        CheckConstraint('net_cents >= 0 AND net_cents = CAST(net_cents AS BIGINT)',name='ck_loyalty_net_cents'),
        CheckConstraint('revision >= 0',name='ck_loyalty_revision'),
    )
    id: Optional[int] = Field(default=None,primary_key=True)
    shop: str = Field(max_length=255,index=True)
    order_id: str = Field(max_length=100,index=True)
    account_id: Optional[int] = Field(default=None,foreign_key='loyalty_account.id',index=True)
    customer_id: Optional[str] = Field(default=None,max_length=100)
    manual_hold: bool = False
    identity_hold: bool = False
    status: str = Field(default='pending',max_length=30,index=True)
    reason: str = Field(default='awaiting_canonical',max_length=100)
    posted_points: int = Field(default=0, sa_column=Column(BigInteger, nullable=False, default=0))
    candidate_points: int = Field(default=0, sa_column=Column(BigInteger, nullable=False, default=0))
    net_cents: int = Field(default=0, sa_column=Column(BigInteger, nullable=False, default=0))
    revision: int = 0
    rule_version: str = Field(default='',max_length=80)
    policy_hash: str = Field(default='',max_length=64)
    basis_hash: str = Field(default='',max_length=64)
    evidence_hash: str = Field(default='',max_length=64)
    evidence_json: str = Field(default='{}',sa_column=Column(Text,nullable=False))
    observed_evidence_json: str = Field(default='{}',sa_column=Column(Text,nullable=False))
    attachment_json: str = Field(default='{}',sa_column=Column(Text,nullable=False))
    source_updated_at: Optional[datetime] = None
    lease_token: Optional[str] = Field(default=None,max_length=64)
    lease_until: Optional[datetime] = Field(default=None,index=True)
    next_check_at: datetime = Field(default_factory=now_utc,index=True)
    created_at: datetime = Field(default_factory=now_utc)
    checked_at: Optional[datetime] = None


class LoyaltyLedger(SQLModel, table=True):
    __tablename__ = 'loyalty_ledger'
    __table_args__ = (
        UniqueConstraint('shop','business_key',name='uq_loyalty_ledger_business'),
        UniqueConstraint('entitlement_id','revision',name='uq_loyalty_ledger_revision'),
        CheckConstraint('delta <> 0 AND delta = CAST(delta AS BIGINT)',name='ck_loyalty_delta_whole'),
        CheckConstraint('resulting_points >= 0 AND resulting_points = CAST(resulting_points AS BIGINT)',name='ck_loyalty_result_whole'),
        CheckConstraint('revision > 0',name='ck_loyalty_ledger_revision'),
    )
    id: Optional[int] = Field(default=None,primary_key=True)
    shop: str = Field(max_length=255,index=True)
    account_id: int = Field(foreign_key='loyalty_account.id',index=True)
    entitlement_id: int = Field(foreign_key='loyalty_entitlement.id',index=True)
    revision: int
    business_key: str = Field(max_length=180)
    delta: int = Field(sa_column=Column(BigInteger, nullable=False))
    resulting_points: int = Field(sa_column=Column(BigInteger, nullable=False))
    reason: str = Field(max_length=100)
    rule_version: str = Field(max_length=80)
    evidence_hash: str = Field(max_length=64)
    evidence_json: str = Field(sa_column=Column(Text,nullable=False))
    actor_user_id: Optional[int] = None
    created_at: datetime = Field(default_factory=now_utc)


class LoyaltyInbox(SQLModel, table=True):
    __tablename__ = 'loyalty_inbox'
    __table_args__ = (
        UniqueConstraint('shop','delivery_id',name='uq_loyalty_inbox_delivery'),
        CheckConstraint('attempts >= 0',name='ck_loyalty_inbox_attempts'),
        CheckConstraint("status IN ('queued','processing','done','review')",name='ck_loyalty_inbox_status'),
    )
    id: Optional[int] = Field(default=None,primary_key=True)
    shop: str = Field(max_length=255,index=True)
    delivery_id: str = Field(max_length=180)
    topic: str = Field(max_length=80)
    order_id: Optional[str] = Field(default=None,max_length=100,index=True)
    payload_hash: str = Field(max_length=64)
    evidence_json: str = Field(sa_column=Column(Text,nullable=False))
    status: str = Field(default='queued',max_length=30,index=True)
    reason: str = Field(default='',max_length=100)
    attempts: int = 0
    lease_token: Optional[str] = Field(default=None,max_length=64)
    lease_until: Optional[datetime] = Field(default=None,index=True)
    available_at: datetime = Field(default_factory=now_utc,index=True)
    received_at: datetime = Field(default_factory=now_utc,index=True)
    completed_at: Optional[datetime] = None


class LoyaltyReconciliation(SQLModel, table=True):
    __tablename__ = 'loyalty_reconciliation'
    __table_args__ = (UniqueConstraint('shop',name='uq_loyalty_reconciliation_shop'),)
    id: Optional[int] = Field(default=None,primary_key=True)
    shop: str = Field(max_length=255)
    policy_hash: str = Field(default='',max_length=64)
    completed_through: Optional[datetime] = None
    window_start: Optional[datetime] = None
    window_end: Optional[datetime] = None
    cursor: Optional[str] = Field(default=None,sa_column=Column(Text))
    cursor_history_json: str = Field(default='[]',sa_column=Column(Text,nullable=False))
    lease_token: Optional[str] = Field(default=None,max_length=64)
    lease_until: Optional[datetime] = None
    status: str = Field(default='pending',max_length=30)
    reason: str = Field(default='',max_length=100)
    checked_at: Optional[datetime] = None


class LoyaltyRedemption(SQLModel, table=True):
    """Durable reservations; terms are snapshotted before any provider call."""
    __tablename__ = 'loyalty_redemption'
    __table_args__ = (
        UniqueConstraint('shop', 'request_key', name='uq_loyalty_redemption_request'),
        UniqueConstraint('shop', 'code', name='uq_loyalty_redemption_code'),
        UniqueConstraint('shop', 'order_id', name='uq_loyalty_redemption_order'),
        CheckConstraint("state IN ('reserved','ready','cancelling','cancelled','committed','restored','review')", name='ck_loyalty_redemption_state'),
        CheckConstraint('points > 0 AND points = CAST(points AS BIGINT)', name='ck_loyalty_redemption_points'),
        CheckConstraint('discount_cents > 0 AND minimum_cents >= discount_cents * 5', name='ck_loyalty_redemption_money'),
    )
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255, index=True)
    account_id: int = Field(foreign_key='loyalty_account.id', index=True)
    customer_id: str = Field(max_length=100)
    request_key: str = Field(max_length=80)
    session_hash: str = Field(max_length=64)
    code: str = Field(max_length=80)
    state: str = Field(default='reserved', max_length=20, index=True)
    points: int = Field(sa_column=Column(BigInteger, nullable=False))
    discount_cents: int = Field(sa_column=Column(BigInteger, nullable=False))
    minimum_cents: int = Field(sa_column=Column(BigInteger, nullable=False))
    rule_version: str = Field(max_length=80)
    eligibility_json: str = Field(default='{}', sa_column=Column(Text, nullable=False))
    provider_id: Optional[str] = Field(default=None, max_length=100)
    order_id: Optional[str] = Field(default=None, max_length=100)
    debit_ledger_id: Optional[int] = Field(default=None, foreign_key='loyalty_ledger.id')
    restore_ledger_id: Optional[int] = Field(default=None, foreign_key='loyalty_ledger.id')
    first_observed_at: Optional[datetime] = None
    order_updated_at: Optional[datetime] = None
    evidence_json: str = Field(default='{}', sa_column=Column(Text, nullable=False))
    observed_order_json: str = Field(default='{}', sa_column=Column(Text, nullable=False))
    manual_decision_hash: str = Field(default='', max_length=64)
    work_generation: int = Field(default=0)
    acknowledged_generation: int = Field(default=0)
    review_cause: str = Field(default='', max_length=100)
    resolved_evidence_hash: str = Field(default='', max_length=64)
    failure_count: int = Field(default=0)
    reason: str = Field(default='', max_length=100)
    created_at: datetime = Field(default_factory=now_utc)
    expires_at: datetime
    checked_at: Optional[datetime] = Field(default=None, index=True)


class LoyaltyMemberCode(SQLModel, table=True):
    """Scannable member codes. Only a hash is stored; no contact fields.

    Keyed by Shopify customer, not by loyalty account, so a card can exist
    before the customer has earned anything. The newest generation that is
    not revoked is the customer's current code.
    """
    __tablename__ = 'loyalty_member_code'
    __table_args__ = (
        UniqueConstraint('shop', 'customer_id', 'generation', name='uq_loyalty_member_code_generation'),
        UniqueConstraint('shop', 'code_hash', name='uq_loyalty_member_code_hash'),
        CheckConstraint('generation > 0', name='ck_loyalty_member_code_generation'),
    )
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255, index=True)
    customer_id: str = Field(max_length=100, index=True)
    generation: int
    code_hash: str = Field(max_length=64)
    created_at: datetime = Field(default_factory=now_utc)
    revoked_at: Optional[datetime] = None


class LoyaltyWalletEnrollment(SQLModel, table=True):
    """Single-use, short-lived sign-up links issued at the register.

    Only a hash of the link token is stored. A row ties the link to the
    customer who was on the cashier's screen; no contact fields.
    """
    __tablename__ = 'loyalty_wallet_enrollment'
    __table_args__ = (
        UniqueConstraint('token_hash', name='uq_loyalty_wallet_enrollment_token'),
        CheckConstraint('expires_at > created_at', name='ck_loyalty_wallet_enrollment_window'),
    )
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255, index=True)
    customer_id: str = Field(max_length=100, index=True)
    token_hash: str = Field(max_length=64)
    session_hash: str = Field(max_length=64)
    created_at: datetime = Field(default_factory=now_utc)
    expires_at: datetime = Field(index=True)
    used_at: Optional[datetime] = None
    platform: Optional[str] = Field(default=None, max_length=20)


class LoyaltyWalletCard(SQLModel, table=True):
    """A rewards card issued to a phone wallet. No contact fields.

    The serial is random and is the only identifier the wallet platform sees.
    One customer may hold several cards (several phones, or a re-added card).
    """
    __tablename__ = 'loyalty_wallet_card'
    __table_args__ = (
        UniqueConstraint('platform', 'serial', name='uq_loyalty_wallet_card_serial'),
        CheckConstraint("platform IN ('apple', 'google')", name='ck_loyalty_wallet_card_platform'),
    )
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255, index=True)
    customer_id: str = Field(max_length=100, index=True)
    platform: str = Field(max_length=20)
    serial: str = Field(max_length=64)
    created_at: datetime = Field(default_factory=now_utc)
    revoked_at: Optional[datetime] = None


class LoyaltyLevelDiscountAudit(SQLModel, table=True):
    """Append-only server authorization log of cashier-initiated POS level discounts.

    No customer contact details; records which verified POS session authorized
    a spend-level line-item discount (matched to orders via 'Degen <Level> #<id>').
    Protected by database immutability triggers on both SQLite and PostgreSQL.
    """
    __tablename__ = 'loyalty_level_discount_audit'
    __table_args__ = (
        CheckConstraint('discount_bps > 0 AND discount_bps <= 1000', name='ck_loyalty_level_discount_bps'),
        CheckConstraint('line_count > 0 AND line_count <= 100', name='ck_loyalty_level_discount_lines'),
    )
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255, index=True)
    customer_id: str = Field(max_length=100, index=True)
    session_hash: str = Field(max_length=64)
    level_name: str = Field(max_length=20)
    discount_bps: int
    line_count: int
    created_at: datetime = Field(default_factory=now_utc, index=True)


class RewardsAppMember(SQLModel, table=True):
    """Customer web app closure state, isolated from the store points ledger.

    Stores only the shop domain, numeric Shopify customer ID, closure
    timestamp and closure count; never stores contact details, names, or OAuth tokens.
    """
    __tablename__ = 'rewards_app_member'
    __table_args__ = (UniqueConstraint('shop', 'customer', name='uq_rewards_app_member'),)
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255)
    customer: str = Field(max_length=32)
    deletion_requested_at: Optional[datetime] = None
    # Incremented on each closure. Sessions bound to an older value stay invalid.
    session_revision: int = Field(default=0, sa_column_kwargs={'server_default': '0'})


TABLES = [m.__table__ for m in (LoyaltyAccount,LoyaltyEntitlement,LoyaltyLedger,LoyaltyInbox,LoyaltyReconciliation,LoyaltyRedemption,LoyaltyMemberCode,LoyaltyWalletEnrollment,LoyaltyWalletCard,LoyaltyLevelDiscountAudit)]


class RewardsDeletionRequest(SQLModel, table=True):
    """Pending account erasure requests, distinct from reversible access closure."""
    __tablename__ = 'rewards_deletion_request'
    __table_args__ = (UniqueConstraint('shop', 'customer', name='uq_rewards_deletion_request'),)
    id: Optional[int] = Field(default=None, primary_key=True)
    shop: str = Field(max_length=255)
    customer: str = Field(max_length=32)
    requested_at: datetime = Field(default_factory=now_utc)

    @property
    def target_at(self) -> datetime:
        return self.requested_at + timedelta(days=30)


CUSTOMER_TABLES = [RewardsAppMember.__table__, RewardsDeletionRequest.__table__]
