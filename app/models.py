from __future__ import annotations

from datetime import date, datetime, timezone
from collections.abc import Iterable
from typing import Optional
from sqlalchemy import Column, Index, LargeBinary, UniqueConstraint
from sqlmodel import SQLModel, Field


class SmsOutbox(SQLModel, table=True):
    """One delivery intent per committed portal notification; no plaintext PII."""
    id: Optional[int] = Field(default=None, primary_key=True)
    notification_id: int = Field(unique=True, index=True)
    user_id: int = Field(index=True)
    phone_binding: str
    phone_fingerprint: str = Field(index=True)
    phone_label: str
    status: str = Field(default="queued", index=True)
    attempts: int = 0
    attempt_token: str = Field(default="", index=True)
    provider_sid: str = Field(default="", index=True)
    error_code: str = ""
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    next_attempt_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc), index=True)
    expires_at: datetime


class SmsSuppression(SQLModel, table=True):
    phone_fingerprint: str = Field(primary_key=True)
    blocked: bool = True
    # START does not erase this: a fresh app opt-in is required after STOP.
    stopped_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class SmsInboundEvent(SQLModel, table=True):
    message_sid: str = Field(primary_key=True)
    phone_fingerprint: str = Field(index=True)
    event: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class SmsDispatchLease(SQLModel, table=True):
    id: int = Field(default=1, primary_key=True)
    owner: str = ""
    until: datetime = Field(default_factory=lambda: datetime(1970, 1, 1, tzinfo=timezone.utc))

PARSE_PENDING = "pending"
PARSE_PROCESSING = "processing"
PARSE_PARSED = "parsed"
PARSE_FAILED = "failed"
PARSE_REVIEW_REQUIRED = "review_required"
PARSE_IGNORED = "ignored"

LEGACY_PARSE_STATUS_ALIASES = {
    "queued": PARSE_PENDING,
    "needs_review": PARSE_REVIEW_REQUIRED,
    "deleted": PARSE_IGNORED,
}

ACTIVE_PARSE_STATUSES = {PARSE_PENDING, PARSE_PROCESSING}
TERMINAL_PARSE_STATUSES = {PARSE_PARSED, PARSE_FAILED, PARSE_REVIEW_REQUIRED, PARSE_IGNORED}
ALL_PARSE_STATUSES = ACTIVE_PARSE_STATUSES | TERMINAL_PARSE_STATUSES

BACKFILL_QUEUED = "queued"
BACKFILL_PROCESSING = "processing"
BACKFILL_COMPLETED = "completed"
BACKFILL_CANCELLED = "cancelled"
BACKFILL_FAILED = "failed"
BACKFILL_TERMINAL_STATUSES = {BACKFILL_COMPLETED, BACKFILL_CANCELLED, BACKFILL_FAILED}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def normalize_parse_status(
    value: Optional[str],
    *,
    is_deleted: bool = False,
    needs_review: bool = False,
) -> str:
    if is_deleted:
        return PARSE_IGNORED
    if needs_review:
        return PARSE_REVIEW_REQUIRED

    normalized = (value or "").strip().lower()
    if not normalized:
        return PARSE_PENDING
    return LEGACY_PARSE_STATUS_ALIASES.get(normalized, normalized)


def is_pending_parse_status(value: Optional[str]) -> bool:
    return normalize_parse_status(value) == PARSE_PENDING


def is_review_required_status(value: Optional[str], *, needs_review: bool = False) -> bool:
    return normalize_parse_status(value, needs_review=needs_review) == PARSE_REVIEW_REQUIRED


def expand_parse_status_filter_values(values: Iterable[str]) -> set[str]:
    expanded: set[str] = set()
    requested = {normalize_parse_status(value) for value in values if value}

    for raw_value, canonical_value in LEGACY_PARSE_STATUS_ALIASES.items():
        if canonical_value in requested:
            expanded.add(raw_value)

    expanded.update(requested)
    return expanded


def normalize_money_value(value: Optional[float]) -> float:
    if value is None:
        return 0.0
    return round(float(value), 2)


def signed_money_delta(money_in: Optional[float], money_out: Optional[float]) -> float:
    return round(normalize_money_value(money_in) - normalize_money_value(money_out), 2)


class WatchedChannel(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)

    channel_id: str = Field(index=True, unique=True)
    channel_name: Optional[str] = Field(default=None, index=True)

    is_enabled: bool = Field(default=True, index=True)
    backfill_enabled: bool = Field(default=True, index=True)
    backfill_after: Optional[datetime] = Field(default=None, index=True)
    backfill_before: Optional[datetime] = Field(default=None, index=True)

    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class AvailableDiscordChannel(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    channel_id: str = Field(index=True, unique=True)
    channel_name: str = Field(index=True)
    guild_id: Optional[str] = Field(default=None, index=True)
    guild_name: Optional[str] = Field(default=None, index=True)
    category_name: Optional[str] = Field(default=None, index=True)
    label: str = Field(index=True)
    created_at_discord: Optional[datetime] = Field(default=None, index=True)
    last_message_at: Optional[datetime] = Field(default=None, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class DiscordMessage(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)

    discord_message_id: str = Field(index=True, unique=True)
    guild_id: Optional[str] = Field(default=None, index=True)
    channel_id: str = Field(index=True)
    channel_name: Optional[str] = Field(default=None, index=True)

    author_id: Optional[str] = Field(default=None)
    author_name: Optional[str] = Field(default=None)

    content: str = ""
    attachment_urls_json: str = "[]"

    created_at: datetime = Field(index=True)
    ingested_at: datetime = Field(default_factory=utcnow, index=True)
    last_seen_at: Optional[datetime] = Field(default=None, index=True)
    edited_at: Optional[datetime] = None
    deleted_at: Optional[datetime] = Field(default=None, index=True)
    is_deleted: bool = Field(default=False, index=True)

    stitched_group_id: Optional[str] = Field(default=None, index=True)
    stitched_primary: bool = Field(default=False, index=True)
    stitched_message_ids_json: str = "[]"
    last_stitched_at: Optional[datetime] = Field(default=None, index=True)

    parse_status: str = Field(default=PARSE_PENDING, index=True)
    parse_attempts: int = Field(default=0)
    last_error: Optional[str] = None
    active_reparse_run_id: Optional[str] = Field(default=None, index=True)
    last_parse_input_fingerprint: Optional[str] = None
    last_successful_parse_status: Optional[str] = None

    deal_type: Optional[str] = None
    amount: Optional[float] = None
    payment_method: Optional[str] = None
    cash_direction: Optional[str] = None
    category: Optional[str] = None

    item_names_json: str = "[]"
    items_in_json: str = "[]"
    items_out_json: str = "[]"

    trade_summary: Optional[str] = None
    notes: Optional[str] = None
    confidence: Optional[float] = None
    needs_review: bool = Field(default=False)
    image_summary: Optional[str] = None
    reviewed_by: Optional[str] = Field(default=None, index=True)
    reviewed_at: Optional[datetime] = Field(default=None, index=True)

    entry_kind: Optional[str] = Field(default=None, index=True)
    money_in: Optional[float] = None
    money_out: Optional[float] = None
    expense_category: Optional[str] = Field(default=None, index=True)

    # Populated when the rules-based parse and the AI parse disagree on a
    # key field (deal_type, amount, payment_method, cash_direction). Stores
    # JSON of the form {"rule": {...}, "ai": {...}, "fields": [...]}.
    parse_disagreement_json: Optional[str] = Field(default=None)
    photo_trade_comparison_json: Optional[str] = Field(default=None)

    # Populated by the AI review resolver agent. Stores JSON of the form
    # {"resolution": "auto_resolved" | "needs_human",
    #  "confidence": 0..1,
    #  "reasoning": "...", "proposed_parse": {...}, "resolved_at": "..."}.
    ai_resolver_reasoning_json: Optional[str] = Field(default=None)


class AttachmentAsset(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    message_id: int = Field(index=True, foreign_key="discordmessage.id")
    source_url: str = Field(index=True)
    filename: Optional[str] = None
    content_type: Optional[str] = None
    is_image: bool = Field(default=False, index=True)
    data: bytes = Field(sa_column=Column(LargeBinary, nullable=False))
    created_at: datetime = Field(default_factory=utcnow, index=True)


class ParseAttempt(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    message_id: int = Field(index=True, foreign_key="discordmessage.id")
    attempt_number: int
    started_at: datetime = Field(default_factory=utcnow)
    finished_at: Optional[datetime] = None
    success: bool = False
    error: Optional[str] = None
    model_used: Optional[str] = None
    provider_used: Optional[str] = None
    input_tokens: Optional[int] = None
    cached_input_tokens: Optional[int] = None
    output_tokens: Optional[int] = None
    total_tokens: Optional[int] = None
    estimated_cost_usd: Optional[float] = None


class ReparseRun(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    run_id: str = Field(index=True, unique=True)
    source: str = Field(default="unknown", index=True)
    reason: Optional[str] = Field(default=None)

    requested_at: datetime = Field(default_factory=utcnow, index=True)
    finished_at: Optional[datetime] = Field(default=None, index=True)
    duration_ms: Optional[int] = None

    range_after: Optional[datetime] = Field(default=None, index=True)
    range_before: Optional[datetime] = Field(default=None, index=True)
    channel_id: Optional[str] = Field(default=None, index=True)
    requested_statuses_json: str = "[]"

    include_reviewed: bool = Field(default=False)
    force_reviewed: bool = Field(default=False)

    selected_count: int = Field(default=0)
    queued_count: int = Field(default=0)
    already_queued_count: int = Field(default=0)
    skipped_reviewed_count: int = Field(default=0)
    succeeded_count: int = Field(default=0)
    failed_count: int = Field(default=0)

    first_message_id: Optional[int] = None
    last_message_id: Optional[int] = None
    first_message_created_at: Optional[datetime] = Field(default=None, index=True)
    last_message_created_at: Optional[datetime] = Field(default=None, index=True)

    status: str = Field(default="queued", index=True)
    error_message: Optional[str] = None


class Transaction(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    source_message_id: int = Field(index=True, unique=True, foreign_key="discordmessage.id")
    source_kind: str = Field(default="discord", index=True)
    source_external_id: Optional[str] = Field(default=None, index=True)

    discord_message_id: Optional[str] = Field(default=None, index=True)
    guild_id: Optional[str] = Field(default=None, index=True)
    channel_id: Optional[str] = Field(default=None, index=True)
    channel_name: Optional[str] = Field(default=None, index=True)
    author_name: Optional[str] = Field(default=None, index=True)
    occurred_at: datetime = Field(index=True)

    parse_status: Optional[str] = Field(default=None, index=True)
    deal_type: Optional[str] = Field(default=None, index=True)
    entry_kind: Optional[str] = Field(default=None, index=True)
    payment_method: Optional[str] = Field(default=None, index=True)
    cash_direction: Optional[str] = Field(default=None, index=True)
    category: Optional[str] = Field(default=None, index=True)
    expense_category: Optional[str] = Field(default=None, index=True)

    amount: Optional[float] = None
    money_in: Optional[float] = None
    money_out: Optional[float] = None

    needs_review: bool = Field(default=False, index=True)
    confidence: Optional[float] = None
    notes: Optional[str] = None
    trade_summary: Optional[str] = None
    source_content: str = ""
    is_deleted: bool = Field(default=False, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class TransactionItem(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    transaction_id: int = Field(index=True, foreign_key="transaction.id")
    direction: str = Field(index=True)
    item_name: str
    created_at: datetime = Field(default_factory=utcnow, index=True)


class GmailConnection(SQLModel, table=True):
    __tablename__ = "gmail_connections"

    id: Optional[int] = Field(default=None, primary_key=True)
    email_address: str = Field(index=True, unique=True)
    refresh_token_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary, nullable=True))
    access_token_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary, nullable=True))
    access_token_expires_at: Optional[datetime] = Field(default=None, index=True)
    scopes_json: str = "[]"
    status: str = Field(default="active", index=True)
    sync_query: str = ""
    history_id: Optional[str] = Field(default=None, index=True)
    last_sync_at: Optional[datetime] = Field(default=None, index=True)
    last_sync_error: Optional[str] = None
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class GmailSyncRun(SQLModel, table=True):
    __tablename__ = "gmail_sync_runs"

    id: Optional[int] = Field(default=None, primary_key=True)
    connection_id: int = Field(index=True, foreign_key="gmail_connections.id")
    status: str = Field(default="running", index=True)
    query: str = ""
    scanned_count: int = 0
    imported_count: int = 0
    transaction_count: int = 0
    error: Optional[str] = None
    started_at: datetime = Field(default_factory=utcnow, index=True)
    finished_at: Optional[datetime] = Field(default=None, index=True)


class GmailReceipt(SQLModel, table=True):
    __tablename__ = "gmail_receipts"

    id: Optional[int] = Field(default=None, primary_key=True)
    connection_id: Optional[int] = Field(default=None, index=True, foreign_key="gmail_connections.id")
    gmail_message_id: str = Field(index=True, unique=True)
    thread_id: Optional[str] = Field(default=None, index=True)
    sender: str = Field(default="", index=True)
    subject: str = Field(default="", index=True)
    received_at: Optional[datetime] = Field(default=None, index=True)
    detected_vendor: str = Field(default="", index=True)
    detected_type: str = Field(default="receipt", index=True)
    total_amount: Optional[float] = Field(default=None, index=True)
    tender: Optional[str] = Field(default=None, index=True)
    status: str = Field(default="unmatched", index=True)
    confidence: str = Field(default="low", index=True)
    snippet: str = ""
    parsed_json: str = "{}"
    raw_text: str = ""
    dedupe_hash: str = Field(default="", index=True)
    transaction_id: Optional[int] = Field(default=None, index=True, foreign_key="transaction.id")
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class GmailReceiptLineItem(SQLModel, table=True):
    __tablename__ = "gmail_receipt_line_items"

    id: Optional[int] = Field(default=None, primary_key=True)
    gmail_receipt_id: int = Field(index=True, foreign_key="gmail_receipts.id")
    row_index: int = Field(index=True)
    name: str
    set_name: Optional[str] = Field(default=None, index=True)
    card_number: Optional[str] = Field(default=None, index=True)
    condition: Optional[str] = Field(default=None, index=True)
    language: Optional[str] = Field(default=None, index=True)
    print_type: Optional[str] = Field(default=None, index=True)
    quantity: int = Field(default=1, index=True)
    cash_amount: Optional[float] = None
    credit_amount: Optional[float] = None
    notes: Optional[str] = None
    raw_json: str = "{}"
    created_at: datetime = Field(default_factory=utcnow, index=True)


class GmailEvidenceLink(SQLModel, table=True):
    __tablename__ = "gmail_evidence_links"

    __table_args__ = (UniqueConstraint("gmail_receipt_id", "bank_transaction_id"),)

    id: Optional[int] = Field(default=None, primary_key=True)
    gmail_receipt_id: int = Field(index=True, foreign_key="gmail_receipts.id")
    bank_transaction_id: Optional[int] = Field(default=None, index=True, foreign_key="bank_transactions.id")
    transaction_id: Optional[int] = Field(default=None, index=True, foreign_key="transaction.id")
    link_status: str = Field(default="linked", index=True)
    linked_by: Optional[str] = Field(default=None, index=True)
    linked_at: datetime = Field(default_factory=utcnow, index=True)
    note: Optional[str] = None


class ReviewCorrection(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    source_message_id: int = Field(index=True, unique=True, foreign_key="discordmessage.id")
    normalized_text: str = Field(index=True)
    pattern_type: Optional[str] = Field(default=None, index=True)

    deal_type: Optional[str] = Field(default=None, index=True)
    amount: Optional[float] = None
    payment_method: Optional[str] = Field(default=None, index=True)
    cash_direction: Optional[str] = Field(default=None, index=True)
    category: Optional[str] = Field(default=None, index=True)
    entry_kind: Optional[str] = Field(default=None, index=True)
    expense_category: Optional[str] = Field(default=None, index=True)

    notes: Optional[str] = None
    trade_summary: Optional[str] = None
    items_in_json: str = "[]"
    items_out_json: str = "[]"
    item_names_json: str = "[]"
    confidence: Optional[float] = None
    correction_source: str = Field(default="manual_edit", index=True)
    parsed_before_json: str = "{}"
    corrected_after_json: str = "{}"
    field_diffs_json: str = "{}"
    features_json: str = "{}"

    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class BookkeepingImport(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    show_label: str = Field(index=True)
    show_date: Optional[datetime] = Field(default=None, index=True)
    range_start: Optional[datetime] = Field(default=None, index=True)
    range_end: Optional[datetime] = Field(default=None, index=True)
    source_kind: str = Field(default="upload", index=True)
    source_name: Optional[str] = None
    source_url: Optional[str] = None
    row_count: int = Field(default=0)
    created_at: datetime = Field(default_factory=utcnow, index=True)


class BookkeepingEntry(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    import_id: int = Field(index=True, foreign_key="bookkeepingimport.id")
    row_index: int = Field(index=True)
    sheet_name: Optional[str] = Field(default=None, index=True)
    occurred_at: Optional[datetime] = Field(default=None, index=True)
    entry_kind: Optional[str] = Field(default=None, index=True)
    amount: Optional[float] = None
    payment_method: Optional[str] = Field(default=None, index=True)
    category: Optional[str] = Field(default=None, index=True)
    notes: Optional[str] = None
    raw_row_json: str = "{}"
    matched_transaction_id: Optional[int] = Field(default=None, index=True)
    match_status: Optional[str] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)


class BankStatementImport(SQLModel, table=True):
    __tablename__ = "bank_statement_imports"

    id: Optional[int] = Field(default=None, primary_key=True)
    label: str = Field(index=True)
    account_label: str = Field(index=True)
    account_type: str = Field(default="checking", index=True)
    source_kind: str = Field(default="upload", index=True)
    source_name: Optional[str] = Field(default=None, index=True)
    file_hash: Optional[str] = Field(default=None, index=True)
    provider: Optional[str] = Field(default=None, index=True)
    provider_item_id: Optional[str] = Field(default=None, index=True)
    provider_account_id: Optional[str] = Field(default=None, index=True)
    sync_cursor: Optional[str] = None
    last_sync_at: Optional[datetime] = Field(default=None, index=True)
    last_sync_error: Optional[str] = None
    row_count: int = Field(default=0)
    range_start: Optional[datetime] = Field(default=None, index=True)
    range_end: Optional[datetime] = Field(default=None, index=True)
    total_credits: float = 0.0
    total_debits: float = 0.0
    net_amount: float = 0.0
    created_at: datetime = Field(default_factory=utcnow, index=True)


class BankTransaction(SQLModel, table=True):
    __tablename__ = "bank_transactions"

    id: Optional[int] = Field(default=None, primary_key=True)
    import_id: int = Field(index=True, foreign_key="bank_statement_imports.id")
    row_index: int = Field(index=True)
    account_label: str = Field(index=True)
    account_type: str = Field(default="checking", index=True)
    posted_at: Optional[datetime] = Field(default=None, index=True)
    transaction_at: Optional[datetime] = Field(default=None, index=True)
    description: str = ""
    description_stem: str = Field(default="", index=True)
    details: Optional[str] = Field(default=None, index=True)
    raw_type: Optional[str] = Field(default=None, index=True)
    amount: float = Field(default=0.0, index=True)
    balance: Optional[float] = None
    check_or_slip: Optional[str] = None
    classification: str = Field(default="needs_review", index=True)
    confidence: str = Field(default="low", index=True)
    expense_category: str = Field(default="uncategorized", index=True)
    expense_subcategory: Optional[str] = Field(default=None, index=True)
    category_confidence: str = Field(default="low", index=True)
    category_reason: str = ""
    match_reason: str = ""
    matched_transaction_id: Optional[int] = Field(default=None, index=True, foreign_key="transaction.id")
    matched_source_message_id: Optional[int] = Field(default=None, index=True)
    matched_platform: Optional[str] = Field(default=None, index=True)
    match_override_status: Optional[str] = Field(default=None, index=True)
    match_override_note: Optional[str] = None
    # Evidence exception, independent of editable matching/review notes.
    discord_overlap_unresolved: bool = False
    discord_overlap_note: Optional[str] = None
    match_override_at: Optional[datetime] = Field(default=None, index=True)
    match_override_by: Optional[str] = Field(default=None, index=True)
    review_status: str = Field(default="open", index=True)
    review_note: Optional[str] = None
    allocations_json: str = "[]"
    provider_transaction_id: Optional[str] = Field(default=None, index=True)
    pending: bool = Field(default=False, index=True)
    pending_transaction_id: Optional[str] = Field(default=None, index=True)
    is_removed: bool = Field(default=False, index=True)
    raw_row_json: str = "{}"
    # Deterministic dedupe key derived from (account, posted date, amount,
    # normalized description, ...) plus an occurrence counter. Lets overlapping
    # CSV imports skip rows that were already ingested while still allowing
    # legitimately repeating same-day transactions to land.
    row_dedupe_key: Optional[str] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class LedgerRule(SQLModel, table=True):
    __tablename__ = "ledger_rules"

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(index=True)
    description: str = ""
    conditions_json: str = Field(default="{}")
    actions_json: str = Field(default="{}")
    status: str = Field(default="active", index=True)
    created_by: Optional[str] = Field(default=None, index=True)
    applied_count: int = Field(default=0)
    last_applied_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class BankFeedConnection(SQLModel, table=True):
    __tablename__ = "bank_feed_connections"

    id: Optional[int] = Field(default=None, primary_key=True)
    provider: str = Field(default="plaid", index=True)
    provider_item_id: str = Field(index=True, unique=True)
    access_token_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary, nullable=True))
    institution_id: Optional[str] = Field(default=None, index=True)
    institution_name: Optional[str] = Field(default=None, index=True)
    status: str = Field(default="active", index=True)
    cursor: Optional[str] = None
    last_sync_at: Optional[datetime] = Field(default=None, index=True)
    last_sync_error: Optional[str] = None
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class BankFeedAccount(SQLModel, table=True):
    __tablename__ = "bank_feed_accounts"

    id: Optional[int] = Field(default=None, primary_key=True)
    connection_id: int = Field(index=True, foreign_key="bank_feed_connections.id")
    bank_import_id: Optional[int] = Field(default=None, index=True, foreign_key="bank_statement_imports.id")
    provider_account_id: str = Field(index=True, unique=True)
    account_label: str = Field(index=True)
    account_type: str = Field(default="checking", index=True)
    account_subtype: Optional[str] = Field(default=None, index=True)
    official_name: Optional[str] = None
    mask: Optional[str] = Field(default=None, index=True)
    current_balance: Optional[float] = None
    available_balance: Optional[float] = None
    iso_currency_code: Optional[str] = Field(default=None, index=True)
    is_active: bool = Field(default=True, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class ShopifyOrder(SQLModel, table=True):
    __tablename__ = "shopify_orders"

    id: Optional[int] = Field(default=None, primary_key=True)
    shopify_order_id: str = Field(index=True, unique=True)
    order_number: str = Field(index=True)
    created_at: datetime = Field(index=True)
    updated_at: datetime = Field(index=True)
    customer_name: Optional[str] = Field(default=None, index=True)
    customer_email: Optional[str] = Field(default=None, index=True)
    total_price: float = 0.0
    subtotal_price: float = 0.0
    total_tax: Optional[float] = None
    subtotal_ex_tax: Optional[float] = None
    financial_status: str = Field(default="", index=True)
    fulfillment_status: Optional[str] = Field(default=None, index=True)
    line_items_json: str = "[]"
    line_items_summary_json: str = "[]"
    raw_payload: str = "{}"
    source: str = Field(default="webhook", index=True)
    received_at: datetime = Field(default_factory=utcnow, index=True)


class TikTokAuth(SQLModel, table=True):
    __tablename__ = "tiktok_auth"

    id: Optional[int] = Field(default=None, primary_key=True)
    tiktok_shop_id: str = Field(index=True, unique=True)
    shop_cipher: Optional[str] = Field(default=None, index=True)
    seller_id: Optional[str] = Field(default=None, index=True)
    open_id: Optional[str] = Field(default=None, index=True)
    shop_name: Optional[str] = Field(default=None, index=True)
    shop_region: Optional[str] = Field(default=None, index=True)
    seller_name: Optional[str] = Field(default=None, index=True)
    app_key: Optional[str] = Field(default=None, index=True)
    redirect_uri: Optional[str] = None
    access_token: Optional[str] = None
    refresh_token: Optional[str] = None
    access_token_expires_at: Optional[datetime] = Field(default=None, index=True)
    refresh_token_expires_at: Optional[datetime] = Field(default=None, index=True)
    scopes_json: str = Field(default="[]")
    raw_payload: str = Field(default="{}")
    source: str = Field(default="oauth", index=True)
    received_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)
    creator_access_token: Optional[str] = Field(default=None)
    creator_refresh_token: Optional[str] = Field(default=None)
    creator_token_expires_at: Optional[datetime] = Field(default=None)


class TikTokCreatorAuth(SQLModel, table=True):
    __tablename__ = "tiktok_creator_auth"

    id: Optional[int] = Field(default=None, primary_key=True)
    creator_username: str = Field(index=True, unique=True)
    open_id: Optional[str] = Field(default=None, index=True)
    display_name: Optional[str] = Field(default=None, index=True)
    app_key: Optional[str] = Field(default=None, index=True)
    redirect_uri: Optional[str] = None
    access_token: Optional[str] = None
    refresh_token: Optional[str] = None
    access_token_expires_at: Optional[datetime] = Field(default=None, index=True)
    refresh_token_expires_at: Optional[datetime] = Field(default=None, index=True)
    scopes_json: str = Field(default="[]")
    raw_payload: str = Field(default="{}")
    source: str = Field(default="oauth", index=True)
    received_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class TikTokOrder(SQLModel, table=True):
    __tablename__ = "tiktok_orders"

    id: Optional[int] = Field(default=None, primary_key=True)
    tiktok_order_id: str = Field(index=True, unique=True)
    shop_id: Optional[str] = Field(default=None, index=True)
    shop_cipher: Optional[str] = Field(default=None, index=True)
    seller_id: Optional[str] = Field(default=None, index=True)
    order_number: str = Field(index=True)
    created_at: datetime = Field(index=True)
    updated_at: datetime = Field(index=True)
    customer_name: Optional[str] = Field(default=None, index=True)
    customer_email: Optional[str] = Field(default=None, index=True)
    total_price: float = 0.0
    subtotal_price: float = 0.0
    total_tax: Optional[float] = None
    subtotal_ex_tax: Optional[float] = None
    financial_status: str = Field(default="", index=True)
    fulfillment_status: Optional[str] = Field(default=None, index=True)
    order_status: Optional[str] = Field(default=None, index=True)
    currency: Optional[str] = Field(default=None, index=True)
    affiliate_creator_username: Optional[str] = Field(default=None, index=True)
    affiliate_content_type: Optional[str] = Field(default=None, index=True)
    affiliate_content_id: Optional[str] = Field(default=None, index=True)
    affiliate_attribution_json: str = "{}"
    line_items_json: str = "[]"
    line_items_summary_json: str = "[]"
    raw_payload: str = "{}"
    source: str = Field(default="webhook", index=True)
    received_at: datetime = Field(default_factory=utcnow, index=True)


class TikTokWebhookEnrichmentJob(SQLModel, table=True):
    __tablename__ = "tiktok_webhook_enrichment_jobs"

    id: Optional[int] = Field(default=None, primary_key=True)
    tiktok_order_id: str = Field(index=True, unique=True)
    status: str = Field(default="pending", index=True)
    attempts: int = Field(default=0, index=True)
    max_attempts: int = Field(default=5)
    next_attempt_at: Optional[datetime] = Field(default=None, index=True)
    last_attempt_at: Optional[datetime] = Field(default=None, index=True)
    succeeded_at: Optional[datetime] = Field(default=None, index=True)
    last_error: str = Field(default="")
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class TikTokStatement(SQLModel, table=True):
    """One TikTok Shop settlement statement (roughly one per day)."""

    __tablename__ = "tiktok_statements"

    id: Optional[int] = Field(default=None, primary_key=True)
    statement_id: str = Field(index=True, unique=True)
    statement_time: datetime = Field(index=True)
    currency: str = "USD"
    revenue_amount: float = 0.0
    fee_amount: float = 0.0
    shipping_cost_amount: float = 0.0
    adjustment_amount: float = 0.0
    net_sales_amount: float = 0.0
    settlement_amount: float = 0.0
    payment_id: Optional[str] = Field(default=None, index=True)
    payment_status: str = Field(default="", index=True)
    payment_time: Optional[datetime] = None
    transaction_count: int = 0
    transaction_settlement_sum: float = 0.0
    # True once the stored transactions add up to settlement_amount.
    reconciled: bool = Field(default=False, index=True)
    raw_json: str = "{}"
    synced_at: datetime = Field(default_factory=utcnow)


class TikTokStatementTransaction(SQLModel, table=True):
    """An order or adjustment line inside a statement, with TikTok's fee breakdown."""

    __tablename__ = "tiktok_statement_transactions"

    id: Optional[int] = Field(default=None, primary_key=True)
    transaction_id: str = Field(index=True, unique=True)
    statement_id: str = Field(index=True)
    transaction_type: str = Field(default="", index=True)
    order_id: Optional[str] = Field(default=None, index=True)
    order_create_time: Optional[datetime] = Field(default=None, index=True)
    currency: str = "USD"
    revenue_amount: float = 0.0
    fee_tax_amount: float = 0.0
    shipping_cost_amount: float = 0.0
    adjustment_amount: float = 0.0
    settlement_amount: float = 0.0
    fee_breakdown_json: str = "{}"
    raw_json: str = "{}"
    synced_at: datetime = Field(default_factory=utcnow)


class TikTokPayment(SQLModel, table=True):
    """A TikTok Shop payout to the bank."""

    __tablename__ = "tiktok_payments"

    id: Optional[int] = Field(default=None, primary_key=True)
    payment_id: str = Field(index=True, unique=True)
    create_time: datetime = Field(index=True)
    paid_time: Optional[datetime] = Field(default=None, index=True)
    status: str = Field(default="", index=True)
    currency: str = "USD"
    amount: float = 0.0
    settlement_amount: float = 0.0
    reserve_amount: float = 0.0
    # Only the last 4 digits are stored; raw_json has the account masked too.
    bank_account_last4: Optional[str] = None
    raw_json: str = "{}"
    synced_at: datetime = Field(default_factory=utcnow)


class TikTokReturn(SQLModel, table=True):
    """A TikTok return/refund or cancellation request."""

    __tablename__ = "tiktok_returns"

    id: Optional[int] = Field(default=None, primary_key=True)
    # "return:<return_id>" or "cancellation:<cancel_id>"
    record_key: str = Field(index=True, unique=True)
    kind: str = Field(index=True)
    external_id: str = Field(index=True)
    order_id: Optional[str] = Field(default=None, index=True)
    status: str = Field(default="", index=True)
    request_type: str = ""
    reason: str = ""
    reason_text: str = ""
    initiated_by: str = ""
    currency: str = "USD"
    refund_total: float = 0.0
    create_time: Optional[datetime] = Field(default=None, index=True)
    update_time: Optional[datetime] = Field(default=None, index=True)
    line_items_json: str = "[]"
    raw_json: str = "{}"
    synced_at: datetime = Field(default_factory=utcnow)


class TikTokProduct(SQLModel, table=True):
    __tablename__ = "tiktok_products"

    id: Optional[int] = Field(default=None, primary_key=True)
    tiktok_product_id: str = Field(index=True, unique=True)
    shop_id: Optional[str] = Field(default=None, index=True)
    shop_cipher: Optional[str] = Field(default=None, index=True)
    title: str = Field(index=True)
    description: Optional[str] = None
    status: Optional[str] = Field(default=None, index=True)
    audit_status: Optional[str] = Field(default=None, index=True)
    category_id: Optional[str] = Field(default=None, index=True)
    category_name: Optional[str] = None
    brand_id: Optional[str] = None
    brand_name: Optional[str] = None
    main_image_url: Optional[str] = None
    images_json: str = "[]"
    skus_json: str = "[]"
    sales_attributes_json: str = "[]"
    product_attributes_json: str = "[]"
    raw_payload: str = "{}"
    source: str = Field(default="sync", index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)
    synced_at: datetime = Field(default_factory=utcnow, index=True)


STAFF_KIND_STOREFRONT = "storefront"
STAFF_KIND_STREAM = "stream"
STAFF_KIND_PACKING = "packing"
STAFF_KINDS = (STAFF_KIND_STOREFRONT, STAFF_KIND_STREAM, STAFF_KIND_PACKING)

SCHEDULE_CALENDAR_STOREFRONT = STAFF_KIND_STOREFRONT
SCHEDULE_CALENDAR_PACKING = STAFF_KIND_PACKING
SCHEDULE_CALENDARS = (
    SCHEDULE_CALENDAR_STOREFRONT,
    SCHEDULE_CALENDAR_PACKING,
)


class User(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    username: str = Field(index=True, unique=True)
    password_hash: str
    password_salt: str = Field(default="")
    display_name: str = Field(default="")
    role: str = Field(default="viewer", index=True)
    is_active: bool = Field(default=True, index=True)
    # Curated "can this person be put on the schedule?" flag.
    # Defaults to False so new hires are explicit opt-ins by an admin.
    is_schedulable: bool = Field(default=False, index=True)
    # Which side of the shop they work — storefront floor vs stream room.
    # Drives which schedule the admin's add-picker shows them on, and
    # which page (storefront grid vs stream grid) they'll appear in.
    staff_kind: str = Field(default=STAFF_KIND_STOREFRONT, index=True)
    password_changed_at: Optional[datetime] = Field(default=None, index=True)
    session_invalidated_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class EmployeeProfile(SQLModel, table=True):
    user_id: int = Field(primary_key=True, foreign_key="user.id")
    legal_name_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    phone_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    address_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    emergency_contact_name_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    emergency_contact_phone_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    email_ciphertext: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    email_lookup_hash: Optional[str] = Field(default=None, index=True, unique=True)
    hire_date: Optional[date] = Field(default=None, index=True)
    termination_date: Optional[date] = Field(default=None, index=True)
    compensation_type: str = Field(default="hourly", index=True)
    hourly_rate_cents_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    monthly_salary_cents_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    monthly_salary_pay_day: Optional[int] = Field(default=None, index=True)
    payment_method: str = Field(default="cash", index=True)
    clockify_user_id: Optional[str] = Field(default=None, index=True)
    discord_user_id: Optional[str] = Field(default=None, index=True, unique=True)
    discord_username: Optional[str] = Field(default=None, index=True)
    discord_linked_at: Optional[datetime] = Field(default=None, index=True)
    discord_linked_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    onboarding_completed_at: Optional[datetime] = Field(default=None)
    policies_acknowledged_at: Optional[datetime] = Field(default=None)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class RateLimitHit(SQLModel, table=True):
    __tablename__ = "rate_limit_hit"

    id: Optional[int] = Field(default=None, primary_key=True)
    bucket_key: str = Field(index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    expires_at: datetime = Field(index=True)


class EmployeePurgeTombstone(SQLModel, table=True):
    __tablename__ = "employee_purge_tombstone"

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: int = Field(foreign_key="user.id", index=True)
    purged_by_user_id: Optional[int] = Field(
        default=None, foreign_key="user.id", index=True
    )
    restore_until: datetime = Field(index=True)
    restored_at: Optional[datetime] = Field(default=None, index=True)
    snapshot_json: str = "{}"
    created_at: datetime = Field(default_factory=utcnow, index=True)


class EmployeeCompensationHistory(SQLModel, table=True):
    __tablename__ = "employee_compensation_history"
    __table_args__ = (
        UniqueConstraint("user_id", "effective_date", name="uq_employee_comp_user_date"),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: int = Field(foreign_key="user.id", index=True)
    effective_date: date = Field(index=True)
    compensation_type: str = Field(default="hourly", index=True)
    hourly_rate_cents_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    monthly_salary_cents_enc: Optional[bytes] = Field(default=None, sa_column=Column(LargeBinary))
    monthly_salary_pay_day: Optional[int] = Field(default=None, index=True)
    payment_method: str = Field(default="cash", index=True)
    source: str = Field(default="manual", index=True)
    note: str = Field(default="")
    created_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class ClockifyTimeEntry(SQLModel, table=True):
    __tablename__ = "clockify_time_entry"

    id: Optional[int] = Field(default=None, primary_key=True)
    clockify_entry_id: str = Field(index=True, unique=True)
    clockify_user_id: str = Field(index=True)
    user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    workspace_id: str = Field(default="", index=True)
    description: str = Field(default="")
    project_id: Optional[str] = Field(default=None, index=True)
    task_id: Optional[str] = Field(default=None, index=True)
    entry_type: str = Field(default="REGULAR", index=True)
    start_at: Optional[datetime] = Field(default=None, index=True)
    end_at: Optional[datetime] = Field(default=None, index=True)
    duration_seconds: int = Field(default=0)
    is_running: bool = Field(default=False, index=True)
    is_deleted: bool = Field(default=False, index=True)
    source_event: str = Field(default="", index=True)
    raw_payload: str = Field(default="{}")
    received_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class ClockifyWebhookEvent(SQLModel, table=True):
    __tablename__ = "clockify_webhook_event"

    id: Optional[int] = Field(default=None, primary_key=True)
    dedupe_key: str = Field(index=True, unique=True)
    event_type: str = Field(default="", index=True)
    clockify_entry_id: Optional[str] = Field(default=None, index=True)
    clockify_user_id: Optional[str] = Field(default=None, index=True)
    payload_sha256: str = Field(default="", index=True)
    payload_json: str = Field(default="{}")
    processed: bool = Field(default=False, index=True)
    error: Optional[str] = None
    received_at: datetime = Field(default_factory=utcnow, index=True)
    processed_at: Optional[datetime] = Field(default=None, index=True)


class TimecardApproval(SQLModel, table=True):
    __tablename__ = "timecard_approval"
    __table_args__ = (
        UniqueConstraint("user_id", "work_date", name="uq_timecard_approval_user_date"),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: int = Field(foreign_key="user.id", index=True)
    work_date: date = Field(index=True)
    status: str = Field(default="pending", index=True)
    note: str = Field(default="")
    decided_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    decided_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class TimecardExceptionAck(SQLModel, table=True):
    """A manager marking one exception row as handled.

    The exceptions page is derived, not stored -- rows are recomputed from
    Clockify entries, shifts and approvals on every load. With no way to say
    "seen, it is fine", anything a manager had already decided about
    re-rendered forever and the genuinely new rows stopped standing out.

    `fingerprint` is a hash of the week, employee, category and detail text, so
    an ack sticks to that specific row. If the underlying detail changes the
    fingerprint changes and the row comes back -- which is what we want, since
    the information is now different.
    """

    __tablename__ = "timecard_exception_ack"
    __table_args__ = (
        UniqueConstraint("fingerprint", name="uq_timecard_exception_ack_fingerprint"),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    fingerprint: str = Field(index=True)
    week_start: date = Field(index=True)
    user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    category: str = Field(default="", index=True)
    detail: str = Field(default="")
    note: str = Field(default="")
    acked_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    acked_at: datetime = Field(default_factory=utcnow, index=True)


class InviteToken(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    token_hash: str = Field(index=True, unique=True)
    token_lookup_hmac: Optional[bytes] = Field(
        default=None, sa_column=Column(LargeBinary, index=True)
    )
    role: str = Field(default="employee", index=True)
    created_by_user_id: int = Field(foreign_key="user.id", index=True)
    email_hint: Optional[str] = Field(default=None)
    expires_at: datetime = Field(index=True)
    used_at: Optional[datetime] = Field(default=None, index=True)
    used_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    created_at: datetime = Field(default_factory=utcnow, index=True)
    # Wave 4.6: draft-employee flow. When set, consume_invite_token hydrates
    # this User (and their EmployeeProfile) instead of creating a new one.
    # Lets Jeffrey add a legal name + role up front and schedule them BEFORE
    # they accept the invite.
    target_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)


class PasswordResetToken(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    token_hash: str = Field(index=True, unique=True)
    token_lookup_hmac: Optional[bytes] = Field(
        default=None, sa_column=Column(LargeBinary, index=True)
    )
    user_id: int = Field(foreign_key="user.id", index=True)
    expires_at: datetime = Field(index=True)
    used_at: Optional[datetime] = Field(default=None, index=True)
    issued_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    created_at: datetime = Field(default_factory=utcnow, index=True)


class RolePermission(SQLModel, table=True):
    __table_args__ = (UniqueConstraint("role", "resource_key", name="uq_role_resource"),)
    id: Optional[int] = Field(default=None, primary_key=True)
    role: str = Field(index=True)
    resource_key: str = Field(index=True)
    is_allowed: bool = Field(default=False)
    updated_at: datetime = Field(default_factory=utcnow)
    updated_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")


class DashboardWidget(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    widget_key: str = Field(index=True, unique=True)
    title: str = Field(default="")
    description: str = Field(default="")
    default_roles_csv: str = Field(default="")
    display_order: int = Field(default=100, index=True)
    is_registered: bool = Field(default=True)
    created_at: datetime = Field(default_factory=utcnow)


class SupplyRequest(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    submitted_by_user_id: int = Field(foreign_key="user.id", index=True)
    title: str
    description: str = Field(default="")
    urgency: str = Field(default="normal", index=True)
    status: str = Field(default="submitted", index=True)
    approved_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    status_changed_at: Optional[datetime] = Field(default=None, index=True)
    notes: str = Field(default="")
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class BuylistSubmission(SQLModel, table=True):
    __tablename__ = "buylist_submission"

    id: Optional[int] = Field(default=None, primary_key=True)
    submitted_by_user_id: int = Field(foreign_key="user.id", index=True)
    customer_name: str = Field(default="", max_length=200)
    customer_contact: str = Field(default="", max_length=200)
    payment_view: str = Field(default="cash", index=True)
    status: str = Field(default="submitted", index=True)
    totals_json: str = Field(default="{}")
    lines_json: str = Field(default="[]")
    notes: str = Field(default="", max_length=2000)
    decision_notes: str = Field(default="", max_length=2000)
    inventory_result_json: str = Field(default="{}")
    approved_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    paid_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    rejected_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    status_changed_at: Optional[datetime] = Field(default=None, index=True)
    approved_at: Optional[datetime] = Field(default=None, index=True)
    paid_at: Optional[datetime] = Field(default=None, index=True)
    rejected_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class TimeOffRequest(SQLModel, table=True):
    __tablename__ = "time_off_request"

    id: Optional[int] = Field(default=None, primary_key=True)
    submitted_by_user_id: int = Field(foreign_key="user.id", index=True)
    start_date: date = Field(index=True)
    end_date: date = Field(index=True)
    reason: str = Field(default="", max_length=2000)
    status: str = Field(default="submitted", index=True)
    approved_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    status_changed_at: Optional[datetime] = Field(default=None, index=True)
    decision_notes: str = Field(default="", max_length=2000)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class TeamAnnouncement(SQLModel, table=True):
    __tablename__ = "team_announcement"

    id: Optional[int] = Field(default=None, primary_key=True)
    title: str = Field(default="", max_length=200)
    body: str = Field(default="")
    created_by_user_id: int = Field(foreign_key="user.id")
    is_active: bool = Field(default=True, index=True)
    pinned: bool = Field(default=False)
    published_at: datetime = Field(default_factory=utcnow, index=True)
    expires_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class TeamPolicy(SQLModel, table=True):
    __tablename__ = "team_policy"

    id: Optional[int] = Field(default=None, primary_key=True)
    public_id: str = Field(index=True, unique=True)
    title: str = Field(default="", max_length=200)
    body: str = Field(default="")
    version: str = Field(default="v1", max_length=40)
    kind: str = Field(default="policy", index=True)
    requires_acknowledgement: bool = Field(default=True, index=True)
    created_by_user_id: int = Field(foreign_key="user.id", index=True)
    is_active: bool = Field(default=True, index=True)
    published_at: datetime = Field(default_factory=utcnow, index=True)
    archived_at: Optional[datetime] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class TeamInboxRead(SQLModel, table=True):
    """Per-user read marker for an employee Inbox item (portal redesign P4).

    A row means "this user has opened this item". No row means unread.
    New table, so
    ``SQLModel.metadata.create_all`` creates it on SQLite and Postgres; no
    column migration is involved.

    ``item_key`` is a string so items without an integer id (documents,
    keyed by slug) fit the same table: announcement / notification keys are
    ``str(row.id)`` of TeamAnnouncement / AuditLog.
    """

    __tablename__ = "team_inbox_read"
    __table_args__ = (
        UniqueConstraint(
            "user_id", "item_kind", "item_key", name="uq_team_inbox_read_item"
        ),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: int = Field(foreign_key="user.id", index=True)
    item_kind: str = Field(max_length=20)
    item_key: str = Field(max_length=120)
    read_at: datetime = Field(default_factory=utcnow)


class AuditLog(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    actor_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    target_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    action: str = Field(index=True)
    resource_key: Optional[str] = Field(default=None, index=True)
    details_json: str = "{}"
    ip_address: Optional[str] = Field(default=None)
    created_at: datetime = Field(default_factory=utcnow, index=True)


class RuntimeHeartbeat(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    runtime_name: str = Field(index=True, unique=True)
    host_name: Optional[str] = Field(default=None, index=True)
    status: str = Field(default="unknown", index=True)
    details_json: str = "{}"
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class BackfillRequest(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    channel_id: Optional[str] = Field(default=None, index=True)
    after: Optional[datetime] = Field(default=None, index=True)
    before: Optional[datetime] = Field(default=None, index=True)
    limit_per_channel: Optional[int] = None
    oldest_first: bool = Field(default=True, index=True)
    status: str = Field(default=BACKFILL_QUEUED, index=True)
    requested_by: Optional[str] = Field(default=None, index=True)
    result_json: str = "{}"
    error_message: Optional[str] = None
    inserted_count: int = Field(default=0)
    skipped_count: int = Field(default=0)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    started_at: Optional[datetime] = Field(default=None, index=True)
    finished_at: Optional[datetime] = Field(default=None, index=True)


class OperationsLog(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    event_type: str = Field(index=True)
    level: str = Field(default="info", index=True)
    source: str = Field(default="system", index=True)
    message: str
    details_json: str = "{}"
    created_at: datetime = Field(default_factory=utcnow, index=True)


# ---------------------------------------------------------------------------
# Live Hit Tracker
# ---------------------------------------------------------------------------

# Fallback streamer list — used only if no Streamer profiles exist in the DB.
STREAMERS: list[str] = [
    "Jeff",
    "Streamer 2",
    "Streamer 3",
]

PLATFORMS: list[str] = ["TikTok", "Whatnot", "Shopify Live", "YouTube", "Other"]

BIG_HIT_THRESHOLD: float = 50.0

STREAMER_COLORS: list[str] = [
    "#fe2c55", "#25f4ee", "#3ecf8e", "#f59e0b", "#8b5cf6",
    "#ec4899", "#06b6d4", "#84cc16", "#f97316", "#6366f1",
]


class Streamer(SQLModel, table=True):
    __tablename__ = "streamers"

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(index=True)
    display_name: Optional[str] = Field(default=None)
    color: Optional[str] = Field(default=None)
    avatar_emoji: Optional[str] = Field(default=None)
    is_active: bool = Field(default=True, index=True)
    # Optional link back to the User record for this streamer. Lets the
    # stream-manager UI deep-link to the employee's admin profile and
    # share a single schedulable/staff_kind source of truth.
    user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class StreamAccount(SQLModel, table=True):
    __tablename__ = "stream_accounts"

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(index=True)
    platform: str = Field(default="TikTok")
    handle: Optional[str] = Field(default=None)
    is_default: bool = Field(default=False)
    is_active: bool = Field(default=True, index=True)
    sort_order: int = Field(default=0)
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class StreamSchedule(SQLModel, table=True):
    __tablename__ = "stream_schedules"

    id: Optional[int] = Field(default=None, primary_key=True)
    streamer_id: int = Field(index=True)
    stream_account_id: Optional[int] = Field(default=None, index=True)
    date: str = Field(index=True)  # YYYY-MM-DD
    start_time: str  # HH:MM (24h)
    end_time: str    # HH:MM (24h)
    is_overnight: bool = Field(default=False)
    title: Optional[str] = Field(default=None)
    notes: Optional[str] = Field(default=None)
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class LiveHit(SQLModel, table=True):
    __tablename__ = "live_hits"

    id: Optional[int] = Field(default=None, primary_key=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow)
    is_deleted: bool = Field(default=False, index=True)

    hit_at: datetime = Field(default_factory=utcnow, index=True)
    streamer_name: str = Field(index=True)
    customer_name: Optional[str] = Field(default=None, index=True)
    order_number: Optional[str] = Field(default=None, index=True)
    hit_note: str
    estimated_value: Optional[float] = Field(default=None)
    order_value: Optional[float] = Field(default=None)
    platform: Optional[str] = Field(default=None)
    stream_label: Optional[str] = Field(default=None)
    notes: Optional[str] = Field(default=None)
    created_by: Optional[str] = Field(default=None)
    image_filename: Optional[str] = Field(default=None)


class TikTokSyncState(SQLModel, table=True):
    """Singleton row (id=1) that persists the TikTok integration runtime state across restarts."""

    __tablename__ = "tiktok_sync_state"

    id: int = Field(default=1, primary_key=True)
    last_authorization_at: Optional[datetime] = Field(default=None, index=True)
    last_callback_json: str = Field(default="{}")
    last_webhook_at: Optional[datetime] = Field(default=None, index=True)
    last_webhook_json: str = Field(default="{}")
    is_pull_running: bool = Field(default=False)
    last_pull_started_at: Optional[datetime] = Field(default=None, index=True)
    last_pull_finished_at: Optional[datetime] = Field(default=None, index=True)
    last_pull_at: Optional[datetime] = Field(default=None, index=True)
    last_pull_json: str = Field(default="{}")
    last_error: Optional[str] = Field(default=None)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class AppSetting(SQLModel, table=True):
    __tablename__ = "app_settings"
    key: str = Field(primary_key=True)
    value: str = Field(default="")


class OpsBotMemory(SQLModel, table=True):
    __tablename__ = "ops_bot_memory"

    id: Optional[int] = Field(default=None, primary_key=True)
    scope: str = Field(default="owner", index=True)
    key: str = Field(index=True)
    value: str
    tags_json: str = "[]"
    source: str = Field(default="manual", index=True)
    is_active: bool = Field(default=True, index=True)
    created_by: Optional[str] = Field(default=None, index=True)
    updated_by: Optional[str] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)


class OpsAuditLog(SQLModel, table=True):
    __tablename__ = "ops_audit_log"

    id: Optional[int] = Field(default=None, primary_key=True)
    event: str = Field(default="answer", index=True)
    outcome: str = Field(default="ok", index=True)
    discord_user_id: Optional[str] = Field(default=None, index=True)
    discord_channel_id: Optional[str] = Field(default=None, index=True)
    discord_message_id: Optional[str] = Field(default=None, index=True)
    app_user_id: Optional[int] = Field(default=None, foreign_key="user.id", index=True)
    app_role: str = Field(default="", index=True)
    scope: str = Field(default="", index=True)
    scope_reason: str = Field(default="")
    prompt_sha256: Optional[str] = Field(default=None, index=True)
    prompt_preview: str = Field(default="")
    answer_preview: str = Field(default="")
    tool_names_json: str = Field(default="[]")
    tool_calls_json: str = Field(default="[]")
    duration_ms: Optional[int] = Field(default=None, index=True)
    error: str = Field(default="")
    details_json: str = Field(default="{}")
    read_only: bool = Field(default=True, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)


# ---------------------------------------------------------------------------
# Inventory
# ---------------------------------------------------------------------------

INVENTORY_IN_STOCK = "in_stock"
INVENTORY_LISTED = "listed"
INVENTORY_SOLD = "sold"
INVENTORY_HELD = "held"
ALL_INVENTORY_STATUSES = {INVENTORY_IN_STOCK, INVENTORY_LISTED, INVENTORY_SOLD, INVENTORY_HELD}

ITEM_TYPE_SINGLE = "single"
ITEM_TYPE_SLAB = "slab"
ITEM_TYPE_SEALED = "sealed"

GRADING_COMPANIES: list[str] = ["PSA", "BGS", "CGC", "SGC"]
GAMES: list[str] = [
    "Pokemon",
    "Pokemon Japan",
    "Magic",
    "MTG",
    "Yu-Gi-Oh",
    "One Piece",
    "Lorcana",
    "Riftbound",
    "Dragon Ball",
    "Digimon",
    "Flesh and Blood",
    "Weiss Schwarz",
    "Cardfight Vanguard",
    "Union Arena",
    "Sports - Baseball",
    "Sports - Basketball",
    "Sports - Football",
    "Sports - Hockey",
    "Other",
]
CONDITIONS: list[str] = ["NM", "LP", "MP", "HP", "DMG"]
PRICE_SOURCES: list[str] = [
    "scrydex",
    "130point",
    "alt",
    "card_ladder",
    "ximilar",
    "myslabs",
    "pricecharting",
    "slab_comps",
    "manual",
]


class InventoryItem(SQLModel, table=True):
    __tablename__ = "inventory_items"

    id: Optional[int] = Field(default=None, primary_key=True)
    barcode: str = Field(unique=True, index=True)          # e.g. "DGN-000001"
    item_type: str = Field(index=True)                     # "single" | "slab" | "sealed"
    game: str = Field(index=True)                          # "Pokemon" | "MTG" | ...
    card_name: str = Field(index=True)
    set_name: Optional[str] = Field(default=None)
    set_code: Optional[str] = Field(default=None)          # for API lookup
    card_number: Optional[str] = Field(default=None)
    variant: Optional[str] = Field(default=None, index=True)  # Normal | Holofoil | Reverse Holofoil | ...
    sealed_product_kind: Optional[str] = Field(default=None, index=True)
    upc: Optional[str] = Field(default=None, index=True)
    location: Optional[str] = Field(default=None, index=True)
    language: str = Field(default="English")
    condition: Optional[str] = Field(default=None)         # singles: NM/LP/MP/HP/DMG
    quantity: int = Field(default=1)

    # Slab-specific
    grading_company: Optional[str] = Field(default=None, index=True)  # PSA | BGS | CGC | SGC
    grade: Optional[str] = Field(default=None)             # "10" | "9.5" | "9" ...
    cert_number: Optional[str] = Field(default=None, index=True)
    sub_grades_json: str = Field(default="{}")             # BGS sub-grades

    # Pricing
    cost_basis: Optional[float] = Field(default=None)     # what we paid
    auto_price: Optional[float] = Field(default=None)     # latest price lookup
    list_price: Optional[float] = Field(default=None)     # manual override
    last_priced_at: Optional[datetime] = Field(default=None, index=True)
    resticker_alert_active: bool = Field(default=False, index=True)
    resticker_alerted_at: Optional[datetime] = Field(default=None, index=True)
    resticker_resolved_at: Optional[datetime] = Field(default=None, index=True)
    resticker_reference_price: Optional[float] = Field(default=None)
    resticker_alert_price: Optional[float] = Field(default=None)
    resticker_alert_reason: Optional[str] = Field(default=None)

    # Shopify
    shopify_product_id: Optional[str] = Field(default=None, index=True)
    shopify_variant_id: Optional[str] = Field(default=None, index=True)
    shopify_inventory_item_id: Optional[str] = Field(default=None, index=True)
    shopify_location_id: Optional[str] = Field(default=None, index=True)
    shopify_sku: Optional[str] = Field(default=None, index=True)
    shopify_product_handle: Optional[str] = Field(default=None, index=True)
    shopify_product_status: Optional[str] = Field(default=None, index=True)
    shopify_sync_enabled: bool = Field(default=True, index=True)
    shopify_synced_at: Optional[datetime] = Field(default=None, index=True)
    shopify_sync_status: str = Field(default="not_synced", index=True)
    shopify_sync_error: Optional[str] = Field(default=None)
    shopify_last_payload_json: str = Field(default="{}")

    # Status & tracking
    status: str = Field(default=INVENTORY_IN_STOCK, index=True)
    notes: Optional[str] = Field(default=None)
    image_url: Optional[str] = Field(default=None)
    sold_at: Optional[datetime] = Field(default=None, index=True)
    sold_price: Optional[float] = Field(default=None)
    archived_at: Optional[datetime] = Field(default=None, index=True)
    archived_by: Optional[str] = Field(default=None, index=True)
    archive_reason: Optional[str] = Field(default=None)

    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: Optional[datetime] = Field(default=None)


class PriceHistory(SQLModel, table=True):
    __tablename__ = "price_history"

    id: Optional[int] = Field(default=None, primary_key=True)
    item_id: int = Field(foreign_key="inventory_items.id", index=True)
    source: str = Field(index=True)                        # scrydex | 130point | alt | ...
    market_price: Optional[float] = Field(default=None)
    low_price: Optional[float] = Field(default=None)
    high_price: Optional[float] = Field(default=None)
    fetched_at: datetime = Field(default_factory=utcnow, index=True)
    raw_response_json: str = Field(default="{}")


class InventoryStockMovement(SQLModel, table=True):
    __tablename__ = "inventory_stock_movements"
    __table_args__ = (
        Index(
            "idx_inventory_stock_movements_dedupe_key",
            "dedupe_key",
            unique=True,
        ),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    item_id: int = Field(foreign_key="inventory_items.id", index=True)
    reason: str = Field(default="receive", index=True)
    quantity_delta: int
    quantity_before: int
    quantity_after: int
    unit_cost: Optional[float] = Field(default=None)
    total_cost: Optional[float] = Field(default=None)
    location: Optional[str] = Field(default=None, index=True)
    source: Optional[str] = Field(default=None, index=True)
    notes: Optional[str] = Field(default=None)
    dedupe_key: Optional[str] = Field(default=None)
    requested_quantity: Optional[int] = Field(default=None)
    created_by: Optional[str] = Field(default=None, index=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)


class ShopifySyncIssue(SQLModel, table=True):
    __tablename__ = "shopify_sync_issues"

    id: Optional[int] = Field(default=None, primary_key=True)
    issue_key: str = Field(index=True, unique=True)
    issue_type: str = Field(index=True)
    status: str = Field(default="open", index=True)
    severity: str = Field(default="warning", index=True)

    inventory_item_id: Optional[int] = Field(default=None, foreign_key="inventory_items.id", index=True)
    shopify_order_id: Optional[str] = Field(default=None, index=True)
    shopify_order_number: Optional[str] = Field(default=None, index=True)
    shopify_product_id: Optional[str] = Field(default=None, index=True)
    shopify_variant_id: Optional[str] = Field(default=None, index=True)
    shopify_inventory_item_id: Optional[str] = Field(default=None, index=True)
    shopify_location_id: Optional[str] = Field(default=None, index=True)
    shopify_sku: Optional[str] = Field(default=None, index=True)
    shopify_title: Optional[str] = Field(default=None, index=True)

    quantity: int = Field(default=1)
    unit_price: Optional[float] = Field(default=None)
    message: str = Field(default="")
    raw_payload_json: str = Field(default="{}")
    resolution_note: Optional[str] = Field(default=None)
    resolved_by: Optional[str] = Field(default=None, index=True)
    resolved_at: Optional[datetime] = Field(default=None, index=True)

    first_seen_at: datetime = Field(default_factory=utcnow, index=True)
    last_seen_at: datetime = Field(default_factory=utcnow, index=True)
    occurrence_count: int = Field(default=1)


class ShopifySyncJob(SQLModel, table=True):
    __tablename__ = "shopify_sync_jobs"

    id: Optional[int] = Field(default=None, primary_key=True)
    item_id: int = Field(foreign_key="inventory_items.id", index=True)
    action: str = Field(default="sync", index=True)
    status: str = Field(default="pending", index=True)
    source: Optional[str] = Field(default=None, index=True)
    attempts: int = Field(default=0)
    payload_json: str = Field(default="{}")
    last_error: Optional[str] = Field(default=None)
    created_at: datetime = Field(default_factory=utcnow, index=True)
    updated_at: datetime = Field(default_factory=utcnow, index=True)
    processed_at: Optional[datetime] = Field(default=None, index=True)


# ---------------------------------------------------------------------------
# Employee schedule
# ---------------------------------------------------------------------------
# One row per (employee, date). `label` is the free-text cell content the admin
# types in the grid — "10:30 AM - 6:30 PM", "OFF", "Stream", "IF NEEDED",
# "REQUEST", "SHOW", "ALL", etc. `kind` is the semantic bucket derived from the
# label at save time and drives the cell color in both the admin editor and the
# read-only employee view. We store both so the cell renders deterministically
# even if we tweak the label → kind heuristic later, and so filtering by kind
# (e.g. "who's off this week") is cheap.

SHIFT_KIND_WORK = "work"
SHIFT_KIND_OFF = "off"
SHIFT_KIND_SHOW = "show"
SHIFT_KIND_REQUEST = "request"
SHIFT_KIND_STREAM = "stream"
SHIFT_KIND_IF_NEEDED = "if_needed"
SHIFT_KIND_ALL = "all_day"
SHIFT_KIND_BLANK = "blank"

SHIFT_KINDS = (
    SHIFT_KIND_WORK,
    SHIFT_KIND_OFF,
    SHIFT_KIND_SHOW,
    SHIFT_KIND_REQUEST,
    SHIFT_KIND_STREAM,
    SHIFT_KIND_IF_NEEDED,
    SHIFT_KIND_ALL,
    SHIFT_KIND_BLANK,
)


def classify_shift_label(label: str) -> str:
    """Heuristically derive a shift kind from the admin's free-text label.

    Kept simple and deterministic; unit-tested. The rules mirror the
    screenshot that started this feature — labels like "OFF", "SHOW",
    "REQUEST", "Stream", "IF NEEDED", "ALL" get their dedicated colors;
    anything with a time range in it (or anything else non-empty) falls
    into "work".
    """
    s = (label or "").strip()
    if not s:
        return SHIFT_KIND_BLANK
    u = s.upper()
    if u == "OFF":
        return SHIFT_KIND_OFF
    if u == "SHOW":
        return SHIFT_KIND_SHOW
    if u == "REQUEST":
        return SHIFT_KIND_REQUEST
    if u == "ALL":
        return SHIFT_KIND_ALL
    if "STREAM" in u:
        return SHIFT_KIND_STREAM
    if "IF NEEDED" in u:
        return SHIFT_KIND_IF_NEEDED
    return SHIFT_KIND_WORK


class ShiftEntry(SQLModel, table=True):
    # Originally one shift per (user, shift_date) — enforced via a
    # UniqueConstraint. Dropped in the multi-shift refactor: an employee
    # can have multiple shifts on the same day (e.g. "10a-2p + 3p-7p")
    # rendered as stacked pills in the admin schedule grid. `sort_order`
    # keeps them in a stable vertical order within a cell. The matching
    # migration in app/db.py rebuilds the SQLite table and drops the
    # Postgres constraint.
    __tablename__ = "shift_entry"

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: int = Field(foreign_key="user.id", index=True)
    shift_date: date = Field(index=True)
    calendar_kind: str = Field(default=SCHEDULE_CALENDAR_STOREFRONT, index=True)
    label: str = Field(default="")
    kind: str = Field(default=SHIFT_KIND_BLANK, index=True)
    notes: str = Field(default="")
    # Vertical order when multiple shifts share the same (user_id,
    # shift_date). Rows are rendered top-to-bottom by (sort_order, id).
    # Legacy single-shift rows default to 0.
    sort_order: int = Field(default=0, index=True)
    created_by_user_id: int = Field(foreign_key="user.id")
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class ScheduleDayNote(SQLModel, table=True):
    """Per-date metadata for the schedule grid, independent of any one person.

    Currently stores the location header (e.g. "East Bay Santa Clara" for
    the weekend show days) and freeform notes. One row per date so the
    grid can show the same header to everyone. Kept separate from
    ShiftEntry because it's about the *column*, not any single person.
    """
    __tablename__ = "schedule_day_note"

    id: Optional[int] = Field(default=None, primary_key=True)
    day_date: date = Field(index=True, unique=True)
    location_label: str = Field(default="")
    notes: str = Field(default="")
    updated_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class StoreClosure(SQLModel, table=True):
    """A single date the storefront is closed ("holiday" or "custom" day off).

    Independent of ShiftEntry: a closed day doesn't clear anyone's shift,
    it just flags the column so admins know at a glance the store isn't
    open. One row per date. `source` tells us whether the row came from
    the "Legal holidays" checklist ("legal") or was added freehand by an
    admin ("custom"); `holiday_key` is a stable key for legal ones (e.g.
    "christmas", "thanksgiving") so re-checking the same holiday the
    next year matches the prior row instead of duplicating.
    """
    __tablename__ = "store_closure"

    id: Optional[int] = Field(default=None, primary_key=True)
    day_date: date = Field(index=True, unique=True)
    label: str = Field(default="")
    source: str = Field(default="custom")  # "legal" | "custom"
    holiday_key: str = Field(default="")
    created_by_user_id: Optional[int] = Field(default=None, foreign_key="user.id")
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class ScheduleRosterMember(SQLModel, table=True):
    """Per-week schedule roster.

    By default the admin schedule grid shows NO employees — admins add
    people to each calendar/week individually. Membership is tracked per
    Monday-starting week and calendar so rosters can differ week to week
    and a person can be booked on Storefront and Packing in the same week.

    Rows in this table are additive: removing someone from the roster
    does NOT delete their historical shifts, it just hides them from
    that week's editor. Shifts already saved for that week will still
    re-attach them to the grid so we never silently drop data.
    """
    __tablename__ = "schedule_roster_member"
    __table_args__ = (
        UniqueConstraint(
            "week_start",
            "calendar_kind",
            "user_id",
            name="uq_schedule_roster_week_calendar_user",
        ),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    week_start: date = Field(index=True)
    calendar_kind: str = Field(default=SCHEDULE_CALENDAR_STOREFRONT, index=True)
    user_id: int = Field(foreign_key="user.id", index=True)
    added_by_user_id: int = Field(foreign_key="user.id")
    created_at: datetime = Field(default_factory=utcnow)
