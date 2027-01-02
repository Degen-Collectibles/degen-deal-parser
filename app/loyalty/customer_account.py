"""Customer web-app configuration gates and account closure/reopen state.

Account closure revokes active member QR codes, wallet cards, and unused
wallet enrollment links atomically while keeping the store's append-only
points ledger intact.
"""
import hashlib
import re
from urllib.parse import urlsplit

from cryptography.fernet import Fernet
from sqlalchemy import and_, func, or_, text, update
from sqlmodel import Session, select

from . import member_codes
from .models import (LoyaltyAccount, LoyaltyEntitlement, LoyaltyRedemption, LoyaltyWalletCard,
                     LoyaltyWalletEnrollment, RewardsAppMember, RewardsDeletionRequest, now_utc)
from .redemption import available, blocking_review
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


class StaleSession(ValueError):
    """The session predates this member's latest closure."""


def _revision(session, shop, customer):
    value = session.exec(select(RewardsAppMember.session_revision).where(
        RewardsAppMember.shop == shop, RewardsAppMember.customer == customer)).first()
    return 0 if value is None else value


def _closures(session, shop):
    return int(session.exec(select(func.coalesce(func.sum(RewardsAppMember.session_revision), 0)).where(
        RewardsAppMember.shop == shop)).one())


def session_revision(engine, shop, customer):
    with Session(engine) as session:
        return _revision(session, shop, customer)


def closure_count(engine, shop):
    """Shop-wide and monotonic, so a sign-in can be dated before identity is known."""
    with Session(engine) as session:
        return _closures(session, shop)


def revision_for_login(engine, shop, customer, started):
    """Refuse to bind a sign-in that began before a closure to the newer revision."""
    with Session(engine) as session:
        revision = _revision(session, shop, customer)
        if revision and _closures(session, shop) != started:
            raise StaleSession()
        return revision


def _expect(session, shop, customer, expected):
    if expected is not None and _revision(session, shop, customer) != expected:
        raise StaleSession()


def is_closed(engine, shop, customer):
    with Session(engine) as session:
        return session.exec(
            select(RewardsAppMember.id).where(
                RewardsAppMember.shop == shop,
                RewardsAppMember.customer == customer,
                RewardsAppMember.deletion_requested_at.is_not(None),
            )
        ).first() is not None


class IdentificationBlocked(ValueError):
    """The held account cannot safely be identified at the register."""


def _check_order_holds(session, shop, gid, identification_only):
    # Require positive evidence for every hold. Lock orders before the account
    # as in Store.finish so reassignment cannot race this code issuance.
    order = LoyaltyEntitlement
    identity = (LoyaltyAccount.shop == shop, LoyaltyAccount.customer_id == gid)
    account_id = select(LoyaltyAccount.id).where(*identity).scalar_subquery()
    holds = session.exec(select(order.status, order.reason, order.account_id, order.customer_id,
                                order.identity_hold, order.manual_hold).where(
        order.shop == shop, or_(order.customer_id == gid, order.account_id == account_id),
        or_(order.status.not_in(('eligible', 'excluded')), order.identity_hold,
            and_(order.manual_hold, order.reason != 'review_resolved')),
    ).order_by(order.id).with_for_update(read=True)).all()
    if not identification_only:
        if holds:
            # A previously clean dashboard can no longer advertise spending.
            raise ValueError('mobile_order_hold_changed')
        return
    if not holds:
        raise IdentificationBlocked()
    account = session.exec(select(LoyaltyAccount).where(*identity).with_for_update(read=True)).first()
    if not account or account.identity_hold:
        raise IdentificationBlocked()
    allowed = {('review', 'canonical_fetch_failed'), ('review', 'edit_or_exchange_review'),
               ('pending', 'awaiting_canonical'), ('shadow', 'calculated')}
    if any(row.customer_id != gid or row.account_id != account.id or row.identity_hold or row.manual_hold
           or (row.status, row.reason) not in allowed for row in holds):
        raise IdentificationBlocked()
    balance, _ = available(session, account)
    if balance < 0 or session.exec(select(LoyaltyRedemption.id).where(
        LoyaltyRedemption.account_id == account.id, LoyaltyRedemption.state == 'review', blocking_review(),
    ).limit(1)).first() is not None:
        raise IdentificationBlocked()


def issue_member_code_if_open(engine, settings, shop, customer, *, identification_only: bool | None = None,
                              expected_revision=None):
    """Verify account access and issue its code. Recheck the dashboard hold state before issuing a code."""
    gid = member_codes._customer(customer)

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
        _expect(session, shop, customer, expected_revision)
        if identification_only is not None:
            _check_order_holds(session, shop, gid, identification_only)
        return member_codes.issue_in_session(session, settings, shop, customer)

    return _write_transaction(engine, work)


def _pending(session, shop, customer):
    return session.exec(select(RewardsDeletionRequest.id).where(
        RewardsDeletionRequest.shop == shop, RewardsDeletionRequest.customer == customer
    )).first() is not None


def deletion_pending(engine, shop, customer):
    with Session(engine) as session:
        return _pending(session, shop, customer)


def close_account(engine, shop, customer, *, request_deletion=False, expected_revision=None):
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
        if expected_revision is not None and expected_revision != member.session_revision:
            raise StaleSession()
        if member.deletion_requested_at is None or not member.session_revision:
            member.session_revision += 1
        member.deletion_requested_at = member.deletion_requested_at or now
        session.add(member)
        if request_deletion:
            insert_missing(session, RewardsDeletionRequest,
                           dict(shop=shop, customer=customer, requested_at=now), ['shop', 'customer'])
        member_codes.revoke_in_session(session, shop, customer)

    _write_transaction(engine, work)


def reopen_account(engine, shop, customer, *, expected_revision=None):
    """Reopen customer web access. Previously revoked codes/cards remain revoked."""
    member_codes._customer(customer)

    def work(session):
        if engine.dialect.name == 'postgresql':
            session.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': _lock_key(shop, customer)})
        _expect(session, shop, customer, expected_revision)
        if _pending(session, shop, customer):
            raise ValueError('deletion_pending')
        member = session.exec(select(RewardsAppMember).where(
            RewardsAppMember.shop == shop, RewardsAppMember.customer == customer).with_for_update()).first()
        if member is None:
            return
        member.deletion_requested_at = None
        session.add(member)

    _write_transaction(engine, work)
