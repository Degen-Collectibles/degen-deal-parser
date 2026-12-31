"""Rewards-card sign-up links issued at the register. Disabled by default.

The cashier opens a customer; the register shows a QR code holding a
single-use link that expires in ten minutes. The customer scans it with their
own phone, so no sign-in or contact detail is involved. The link token is
random, stored only as a hash, and bound to the customer on the cashier's
screen.
"""
from datetime import timedelta
import hashlib
import io
import random
import re
import secrets
import time

from sqlalchemy import delete, text, update
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlmodel import Session, select

from .config import pilot_allows, pilot_customers, pilot_matches_session
from . import apple_pass, google_pass, member_codes
from .models import LoyaltyWalletCard as Card, LoyaltyWalletEnrollment as Enrollment, now_utc

LIFETIME = timedelta(minutes=10)
KEEP = timedelta(days=1)
TOKEN = re.compile(r'[A-Za-z0-9_-]{43}')
BASE = re.compile(r'https://[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?(:[0-9]{1,5})?')
PLATFORMS = ('apple', 'google')


class WalletError(ValueError):
    pass


def gates(settings):
    """Reasons card sign-up is unavailable; empty when it may run."""
    if not getattr(settings, 'loyalty_wallet_enrollment_enabled', False):
        return ['wallet_enrollment_disabled']
    reasons = list(member_codes.gates(settings))
    if not BASE.fullmatch(getattr(settings, 'loyalty_card_base_url', '') or ''):
        reasons.append('card_base_url_unset')
    return reasons


def platforms(settings):
    """Wallet platforms that can issue a card with the current settings."""
    available = [] if apple_pass.gates(settings) else ['apple']
    if google_pass.configured(settings):
        available.append('google')
    return available


def _hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def _lock_key(purpose, shop, gid):
    digest = hashlib.sha256(f'{purpose}|{shop}|{gid}'.encode()).digest()
    return int.from_bytes(digest[:8], 'big', signed=True)


def _require(settings):
    if gates(settings):
        raise WalletError('wallet_enrollment_unavailable')


def link(settings, token):
    return f'{settings.loyalty_card_base_url}/rewards/card/{token}'


def _write_transaction(engine, operation):
    for attempt in range(5):
        try:
            with Session(engine, expire_on_commit=False) as session:
                if engine.dialect.name == 'sqlite':
                    session.execute(text('BEGIN IMMEDIATE'))
                result = operation(session)
                session.commit()
                return result
        except DBAPIError as exc:
            code = getattr(exc.orig, 'sqlstate', None)
            retry = code in ('40001', '40P01', '55P03') or (
                engine.dialect.name == 'sqlite'
                and isinstance(exc, OperationalError)
                and any(s in str(exc.orig).lower() for s in ('locked', 'busy'))
            )
            if not retry or attempt == 4:
                raise
            time.sleep(min(.05 * 2**attempt, .8) + random.random() * .02)


def create(engine, settings, shop, customer, session_hash, *, now=None):
    """New link for the customer; any earlier unused link of theirs stops working."""
    _require(settings)
    gid = member_codes._customer(customer)
    if not pilot_allows(settings, gid):
        raise WalletError('wallet_enrollment_unavailable')
    now = now or now_utc()
    token = secrets.token_urlsafe(32)

    def work(session):
        if engine.dialect.name == 'postgresql':
            session.execute(text('SELECT pg_advisory_xact_lock(:key)'),
                            {'key': _lock_key('loyalty-wallet-create', shop, gid)})
        if not pilot_matches_session(session, settings) or member_codes.access_blocked(session, shop, gid):
            raise WalletError('wallet_enrollment_unavailable')
        session.exec(delete(Enrollment).where(Enrollment.expires_at < now - KEEP))
        session.exec(update(Enrollment).where(Enrollment.shop == shop, Enrollment.customer_id == gid,
                                              Enrollment.used_at.is_(None), Enrollment.expires_at > now)
                     .values(used_at=now, platform='replaced'))
        session.add(Enrollment(shop=shop, customer_id=gid, token_hash=_hash(token), session_hash=session_hash,
                               created_at=now, expires_at=now + LIFETIME))

    _write_transaction(engine, work)
    return token, now + LIFETIME


def _live(session, token, settings, now):
    if not pilot_matches_session(session, settings):
        return (False,)
    conditions = (Enrollment.token_hash == _hash(token), Enrollment.shop == settings.loyalty_shop_domain,
                  Enrollment.used_at.is_(None), Enrollment.expires_at > now)
    try:
        allowed = pilot_customers(settings)
    except ValueError:
        return (False,)
    if allowed is not None:
        conditions += (Enrollment.customer_id.in_(allowed),)
    return conditions


def valid(engine, settings, token, *, now=None):
    """True while the link can still be used. Reveals nothing about the customer."""
    _require(settings)
    if not isinstance(token, str) or not TOKEN.fullmatch(token):
        return False
    with Session(engine) as session:
        return session.exec(select(Enrollment.id).where(*_live(session, token, settings, now or now_utc()))).first() is not None


def _claim(session, settings, token, platform, now):
    if platform not in PLATFORMS:
        raise WalletError('invalid_platform')
    if not isinstance(token, str) or not TOKEN.fullmatch(token):
        return None
    return session.exec(update(Enrollment).where(*_live(session, token, settings, now))
                        .values(used_at=now, platform=platform).returning(Enrollment.customer_id)).scalar_one_or_none()


def consume(engine, settings, token, platform, *, now=None):
    """Use the link once. Returns the numeric Shopify customer ID, else None."""
    _require(settings)
    now = now or now_utc()

    def work(session):
        gid = _claim(session, settings, token, platform, now)
        return gid.rsplit('/', 1)[1] if gid else None

    return _write_transaction(engine, work)


def issue_apple_pass(engine, settings, token):
    """Commit the single-use claim, member code and card only after signing succeeds."""
    _require(settings)
    shop = settings.loyalty_shop_domain

    def work(session):
        gid = _claim(session, settings, token, 'apple', now_utc())
        if gid is None:
            return None
        code = member_codes.issue_in_session(session, settings, shop, gid.rsplit('/', 1)[1])
        serial = secrets.token_hex(16)
        data = apple_pass.build(settings, serial, code)
        session.add(Card(shop=shop, customer_id=gid, platform='apple', serial=serial))
        return data

    return _write_transaction(engine, work)


def issue_google_pass(engine, settings, token):
    """Commit the single-use claim, member code and card only after JWT signing succeeds."""
    _require(settings)
    shop = settings.loyalty_shop_domain

    def work(session):
        gid = _claim(session, settings, token, 'google', now_utc())
        if gid is None:
            return None
        code = member_codes.issue_in_session(session, settings, shop, gid.rsplit('/', 1)[1])
        serial = secrets.token_hex(16)
        target = google_pass.save_link(settings, serial, code)
        session.add(Card(shop=shop, customer_id=gid, platform='google', serial=serial))
        return target

    return _write_transaction(engine, work)


def qr_png(text):
    """PNG of a QR code for the text, sized for a register screen."""
    import qrcode
    code = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_M, box_size=10, border=4)
    code.add_data(text)
    code.make(fit=True)
    output = io.BytesIO()
    code.make_image(fill_color='black', back_color='white').save(output, format='PNG')
    return output.getvalue()
