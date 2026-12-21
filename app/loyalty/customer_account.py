"""Customer web-app configuration gates and account closure/reopen state.

Account closure revokes active member QR codes, wallet cards, and unused
wallet enrollment links atomically while keeping the store's append-only
points ledger intact.
"""
import hashlib
import re
from urllib.parse import urlsplit

from cryptography.fernet import Fernet
from sqlalchemy import text, update
from sqlmodel import Session, select

from . import member_codes
from .models import LoyaltyWalletCard, LoyaltyWalletEnrollment, RewardsAppMember, RewardsDeletionRequest, now_utc
from .service import insert_missing
from .wallet import _write_transaction, _lock_key as wallet_lock_key

SHOP_DOMAIN = re.compile(r'[a-z0-9-]+\.myshopify\.com')


def gates(settings):
    """Reasons the customer web app cannot run; empty when it may run."""
    if not getattr(settings, 'loyalty_customer_app_enabled', False):
        return ['customer_app_disabled']
    reasons = []
    base = urlsplit(getattr(settings, 'loyalty_card_base_url', '') or '')
    if (base.scheme != 'https' or not base.hostname or base.path or base.query
            or base.fragment or base.username or base.password):
        reasons.append('card_base_url_invalid')
    if not getattr(settings, 'loyalty_customer_client_id', ''):
        reasons.append('customer_client_id_unset')
    shop = getattr(settings, 'loyalty_shop_domain', '') or ''
    if not SHOP_DOMAIN.fullmatch(shop) or getattr(settings, 'shopify_store_domain', '') != shop:
        reasons.append('shop_domain_mismatch')
    try:
        key = settings.loyalty_customer_session_key.get_secret_value().encode()
        Fernet(key)
    except (AttributeError, ValueError, TypeError):
        reasons.append('customer_session_key_invalid')
    return reasons


def _lock_key(shop, customer):
    digest = hashlib.sha256(f'rewards-customer-account|{shop}|{customer}'.encode()).digest()
    return int.from_bytes(digest[:8], 'big', signed=True)


def _member_row(session, shop, customer):
    insert_missing(session, RewardsAppMember, {'shop': shop, 'customer': customer}, ['shop', 'customer'])
    return session.exec(
        select(RewardsAppMember)
        .where(RewardsAppMember.shop == shop, RewardsAppMember.customer == customer)
        .with_for_update()
    ).one()


def is_closed(engine, shop, customer):
    with Session(engine) as session:
        return session.exec(
            select(RewardsAppMember.id).where(
                RewardsAppMember.shop == shop,
                RewardsAppMember.customer == customer,
                RewardsAppMember.deletion_requested_at.is_not(None),
            )
        ).first() is not None


def issue_member_code_if_open(engine, settings, shop, customer):
    """Atomically verify web account is open and return/issue its member code."""
    member_codes._customer(customer)

    def work(session):
        if engine.dialect.name == 'postgresql':
            session.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': _lock_key(shop, customer)})
        closed_row = session.exec(
            select(RewardsAppMember.id).where(
                RewardsAppMember.shop == shop,
                RewardsAppMember.customer == customer,
                RewardsAppMember.deletion_requested_at.is_not(None),
            )
        ).first()
        if closed_row is not None:
            return None
        return member_codes.issue_in_session(session, settings, shop, customer)

    return _write_transaction(engine, work)


def _pending(session, shop, customer):
    return session.exec(select(RewardsDeletionRequest.id).where(
        RewardsDeletionRequest.shop == shop, RewardsDeletionRequest.customer == customer
    )).first() is not None


def deletion_pending(engine, shop, customer):
    with Session(engine) as session:
        return _pending(session, shop, customer)


def close_account(engine, shop, customer, *, request_deletion=False):
    """Close customer web access and revoke active member codes, cards, and links.

    Lock order matches wallet issuance (LoyaltyWalletEnrollment rows first,
    then member-code advisory lock) so concurrent close vs. pass issuance
    cannot deadlock on PostgreSQL.
    """
    gid = member_codes._customer(customer)
    now = now_utc()

    def work(session):
        if engine.dialect.name == 'postgresql':
            session.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': _lock_key(shop, customer)})
            session.execute(text('SELECT pg_advisory_xact_lock(:key)'),
                            {'key': wallet_lock_key('loyalty-wallet-create', shop, gid)})
        session.exec(
            update(LoyaltyWalletEnrollment)
            .where(
                LoyaltyWalletEnrollment.shop == shop,
                LoyaltyWalletEnrollment.customer_id == gid,
                LoyaltyWalletEnrollment.used_at.is_(None),
            )
            .values(used_at=now, platform='revoked')
        )
        session.exec(
            update(LoyaltyWalletCard)
            .where(
                LoyaltyWalletCard.shop == shop,
                LoyaltyWalletCard.customer_id == gid,
                LoyaltyWalletCard.revoked_at.is_(None),
            )
            .values(revoked_at=now)
        )
        member = _member_row(session, shop, customer)
        member.deletion_requested_at = member.deletion_requested_at or now
        session.add(member)
        if request_deletion:
            insert_missing(session, RewardsDeletionRequest,
                           dict(shop=shop, customer=customer, requested_at=now), ['shop', 'customer'])
        member_codes.revoke_in_session(session, shop, customer)

    _write_transaction(engine, work)


def reopen_account(engine, shop, customer):
    """Reopen customer web access. Previously revoked codes/cards remain revoked."""
    member_codes._customer(customer)

    def work(session):
        if engine.dialect.name == 'postgresql':
            session.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': _lock_key(shop, customer)})
        member = _member_row(session, shop, customer)
        if _pending(session, shop, customer):
            raise ValueError('deletion_pending')
        member.deletion_requested_at = None
        session.add(member)

    _write_transaction(engine, work)
