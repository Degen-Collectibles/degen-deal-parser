"""Read-only customer rewards web app (/rewards/app).

Identity comes exclusively from Shopify's Customer Account API (PKCE OAuth).
Separate trusted-IP anonymous throttling prevents unauthenticated callers from
starving authenticated customers.
"""
import logging
from zoneinfo import ZoneInfoNotFoundError
import base64
import hashlib
import hmac
import json
import re
import secrets
import threading
import time
from pathlib import Path
from urllib.parse import urlencode, urlsplit

import httpx
from cryptography.fernet import Fernet, InvalidToken
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from jinja2 import Environment, FileSystemLoader, select_autoescape
from sqlalchemy.exc import SQLAlchemyError

from ..loyalty import adventure, customer_account, member_codes
from ..loyalty.config import pilot_allows, pilot_matches_program, policy_from_settings, posting_gates
from ..loyalty.domain import gid
from ..loyalty.levels import LEVELS, LevelEvidenceError, customer_level, levels_gates, levels_start_at
from ..loyalty.queries import ledger_snapshot
from ..loyalty.redemption import Redemptions
from ..loyalty.reward_policy import Reward, redemption_gates
from ..loyalty.schema import schema_ready
from ..loyalty.service import Store
from ..loyalty.wallet import gates as wallet_gates, platforms, qr_png
from ..rate_limit import _client_ip
from .loyalty_pos import ReadBudget

ROOT = '/rewards/app'
FLOW = '__Host-degen-rewards-flow'
SESSION = '__Host-degen-rewards-session'
QUERY = 'query RewardsIdentity { customer { id } }'
DISCOVERY_TTL_SECONDS = 300
GRANT = 'rewards-mobile-grant'
CHALLENGE = 'rewards-mobile-challenge'
GRANT_TTL_SECONDS = 90 * 86400
KNOWN_TOKEN_SECONDS = 600
HEADERS = {
    'Cache-Control': 'private, no-store',
    'Strict-Transport-Security': 'max-age=31536000',
    # same-origin is required so browsers send a real Origin header on same-origin
    # form POSTs (no-referrer causes browsers to emit Origin: null).
    'Referrer-Policy': 'same-origin',
    'X-Frame-Options': 'DENY',
    'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': (
        "default-src 'none'; style-src 'self'; img-src 'self'; "
        "form-action 'self'; base-uri 'none'; frame-ancestors 'none'"
    ),
}
views = Environment(
    loader=FileSystemLoader(Path(__file__).resolve().parents[1] / 'templates'),
    autoescape=select_autoescape(),
)


def reward_choices(balance):
    return [
        {
            'points': r.points,
            'dollars': r.discount_cents // 100,
            'minimum': r.minimum_cents // 100,
            'remaining': max(0, r.points - balance),
        }
        for r in Reward.approved()
    ]


def _plain_http(request: Request):
    # Only the edge proxy's own report counts; direct local requests carry neither header.
    forwarded = request.headers.get('x-forwarded-proto', '').split(',')[0].strip().lower()
    if forwarded:
        return forwarded == 'http'
    return '"http"' in request.headers.get('cf-visitor', '').replace(' ', '')


def build_router(engine, settings):
    receipts = adventure.event_receipts(settings.loyalty_shop_domain, getattr(settings, 'loyalty_event_orders', ''))

    def require_https(request: Request):
        base = getattr(settings, 'loyalty_card_base_url', '') or ''
        if base.startswith('https://') and _plain_http(request):
            query = '?' + request.url.query if request.url.query else ''
            raise HTTPException(308, headers={**HEADERS, 'Location': base + request.url.path + query})

    router = APIRouter(prefix=ROOT, dependencies=[Depends(require_https)])
    anon_budget = ReadBudget()
    member_budget = ReadBudget()
    # Digests of recently verified mobile tokens. They skip the shared anonymous
    # budget; Shopify still verifies every request.
    known_tokens = {}
    signed_out = {}
    state_lock = threading.Lock()
    discovery_cache = {}
    discovery_lock = threading.Lock()

    def cipher():
        if customer_account.gates(settings):
            return None
        return Fernet(settings.loyalty_customer_session_key.get_secret_value().encode())

    def program_available():
        try:
            return pilot_matches_program(engine, settings)
        except SQLAlchemyError:
            return False

    def allow_anon(request: Request):
        # Per-IP first, so one client's rejected requests cannot drain the shared budget.
        per_ip = min(30, settings.loyalty_pos_session_requests)
        if not anon_budget.allow(per_ip, 'ip:' + _client_ip(request)):
            return False
        return anon_budget.allow(settings.loyalty_pos_total_requests)

    def remember(table, item, until):
        now = time.time()
        with state_lock:
            if len(table) >= 4096:
                for stale in [k for k, v in table.items() if v <= now]:
                    del table[stale]
                if len(table) >= 4096:
                    del table[next(iter(table))]
            table[item] = until

    def remembered(table, item):
        with state_lock:
            return table.get(item, 0) > time.time()

    def seal(key, use, ttl, **fields):
        return key.encrypt(json.dumps(dict(use=use, shop=settings.loyalty_shop_domain,
                                           expires_at=time.time() + ttl, **fields)).encode()).decode()

    def unseal(key, use, ttl, raw):
        if not isinstance(raw, str) or not raw or len(raw) > 4096:
            return {}
        try:
            data = json.loads(key.decrypt(raw.encode(), ttl=ttl))
            if data.get('use') == use and data.get('shop') == settings.loyalty_shop_domain and data['expires_at'] > time.time():
                return data
        except (InvalidToken, KeyError, TypeError, ValueError, AttributeError):
            pass
        return {}

    def member_key(customer):
        secret = settings.loyalty_customer_session_key.get_secret_value().encode()
        return hmac.new(secret, f'rewards-member-key|{settings.loyalty_shop_domain}|{customer}'.encode(),
                        hashlib.sha256).hexdigest()[:32]

    def allow_member(customer: str):
        return member_budget.allow(settings.loyalty_pos_session_requests, 'member:' + customer)

    def read_cookie(request: Request, key: Fernet, name: str, ttl: int):
        raw = request.cookies.get(name, '')
        if not raw or len(raw) > 4096:
            return {}
        try:
            data = json.loads(key.decrypt(raw.encode(), ttl=ttl))
            if (data.get('use') == name and data.get('shop') == settings.loyalty_shop_domain
                    and data['expires_at'] > time.time()):
                if name != SESSION:
                    return data
                if (pilot_allows(settings, data.get('customer')) and program_available()
                        and not remembered(signed_out, data.get('sid'))
                        and data.get('revision', 0) == customer_account.session_revision(
                            engine, settings.loyalty_shop_domain, data['customer'])):
                    return data
        except (InvalidToken, KeyError, TypeError, ValueError, SQLAlchemyError):
            pass
        return {}

    def set_cookie(response: Response, key: Fernet, name: str, ttl: int, **fields):
        value = key.encrypt(json.dumps(dict(
            use=name,
            shop=settings.loyalty_shop_domain,
            expires_at=time.time() + ttl,
            **fields,
        )).encode())
        response.set_cookie(name, value.decode(), max_age=ttl, secure=True, httponly=True, samesite='lax')

    def valid_origin(request: Request):
        return request.headers.getlist('origin') == [settings.loyalty_card_base_url]

    def capabilities(*, redemption_ready=None):
        can_redeem = not bool(redemption_gates(settings))
        if redemption_ready is not None:
            can_redeem = can_redeem and bool(redemption_ready)
        return {
            'pilot': settings.loyalty_pilot_enabled or settings.loyalty_pilot_customer_ids is not None,
            'redemption_available': can_redeem,
            'earning_paused': bool(posting_gates(settings)),
            'wallet_available': not wallet_gates(settings) and bool(platforms(settings)),
            'scan_available': not member_codes.gates(settings),
            'levels_enabled': not bool(levels_gates(settings)),
            'levels': LEVELS,
        }

    def page(status=200, **context):
        redemption_ready = context.pop('redemption_ready', None)
        caps = capabilities(redemption_ready=redemption_ready)
        caps.update(context)
        return HTMLResponse(
            views.get_template('rewards_customer.html').render(**caps),
            status_code=status,
            headers=HEADERS,
        )

    def redirect(url: str):
        return RedirectResponse(url, status_code=303, headers=HEADERS)

    def unavailable():
        return page(503, error='Rewards are temporarily unavailable. Please check again or ask at the register.')

    def too_many():
        return page(429, error='Too many requests. Please wait a minute and try again.')

    def callback_url():
        return settings.loyalty_card_base_url + ROOT + '/callback'

    def discovery(client: httpx.Client, path: str, field: str):
        cache_key = (settings.loyalty_shop_domain, path)
        now = time.monotonic()
        with discovery_lock:
            cached = discovery_cache.get(cache_key)
            if cached and cached[0] > now:
                doc = cached[1]
            else:
                doc = None
        if doc is None:
            result = client.get(f'https://{settings.loyalty_shop_domain}/.well-known/{path}')
            result.raise_for_status()
            doc = result.json()
            if not isinstance(doc, dict):
                raise ValueError('invalid discovery document')
            with discovery_lock:
                discovery_cache[cache_key] = (now + DISCOVERY_TTL_SECONDS, doc)
        url = doc[field]
        if not isinstance(url, str) or urlsplit(url).scheme != 'https':
            raise ValueError('invalid discovery endpoint')
        return url

    def identify(client: httpx.Client, access_token: str):
        endpoint = discovery(client, 'customer-account-api', 'graphql_api')
        identity = client.post(endpoint, headers={'Authorization': access_token}, json={'query': QUERY})
        identity.raise_for_status()
        gid = identity.json()['data']['customer']['id']
        match = re.fullmatch(r'gid://shopify/Customer/([1-9][0-9]{0,15})', gid)
        if not match:
            raise ValueError('missing customer')
        return match[1]

    def member_balance(customer: str):
        shop = settings.loyalty_shop_domain
        snapshot, _ = ledger_snapshot(engine, shop, customer)
        snapshot.pop('customer_id')
        redemptions = Redemptions(Store(engine), policy_getter=lambda: policy_from_settings(settings))
        overview = redemptions.overview(shop, customer)
        snapshot['available_points'] = overview['available_points']
        snapshot['reserved_points'] = overview['reserved_points']
        snapshot['needs_review'] |= overview['needs_review']
        return snapshot, redemptions

    def dashboard(customer: str):
        shop = settings.loyalty_shop_domain
        snapshot, redemptions = member_balance(customer)
        redemption_ready = not bool(redemption_gates(settings)) and redemptions.issuance_ready(shop)
        signup = urlsplit(settings.loyalty_allocation_signup_url)
        signup_url = signup.geturl() if signup.scheme == 'https' and signup.netloc in (
            'degencollectibles.com', 'www.degencollectibles.com', shop) else None
        result = {
            'snapshot': snapshot,
            'announcements': settings.loyalty_customer_announcements,
            'signup_url': signup_url,
            'choices': reward_choices(snapshot['available_points']),
            'redemption_ready': redemption_ready,
        }
        if not levels_gates(settings) and not snapshot['needs_review'] and not snapshot['updates_pending']:
            try:
                result['level'] = customer_level(engine, shop, customer, start_at=levels_start_at(settings))
            except LevelEvidenceError:
                pass
        return result

    def denied(status, access=None):
        return JSONResponse({}, status_code=status,
                            headers={**HEADERS, 'Rewards-Access': access} if access else HEADERS)

    def mobile_key():
        if not settings.loyalty_native_app_enabled or not settings.loyalty_pilot_enabled:
            return None
        return cipher()

    def provider_failure(exc):
        if isinstance(exc, httpx.HTTPStatusError):
            return denied(401 if exc.response.status_code in (401, 403) else 503)
        if isinstance(exc, httpx.HTTPError):
            return denied(503)
        return denied(401)

    def mobile_challenge(request: Request, key):
        if not allow_anon(request):
            return denied(429)
        if request.url.query:
            return denied(401)
        if not schema_ready(engine, include_customer=True) or not program_available():
            return denied(503)
        try:
            started = customer_account.closure_count(engine, settings.loyalty_shop_domain)
        except SQLAlchemyError:
            return denied(503)
        return JSONResponse({'challenge': seal(key, CHALLENGE, 600, started=started)}, headers=HEADERS)

    def mobile_login(request: Request, raw: bytes):
        """Redeem the app's one-time code here, proving a sign-in newer than the last closure."""
        key = mobile_key()
        if key is None:
            return denied(503)
        if not allow_anon(request):
            return denied(429)
        if request.url.query or len(raw) > 8192:
            return denied(401)
        try:
            body = json.loads(raw)
            shop_id = gid('Shop', settings.loyalty_shop_id).rsplit('/', 1)[1]
        except (ValueError, RecursionError):
            return denied(401)
        limits = {'challenge': 4096, 'code': 4096, 'code_verifier': 128, 'client_id': 128, 'redirect_uri': 128}
        if (not isinstance(body, dict) or set(body) != set(limits)
                or any(not isinstance(body[k], str) or not 0 < len(body[k]) <= n for k, n in limits.items())
                or not re.fullmatch(r'[A-Za-z0-9._~-]{43,128}', body['code_verifier'])
                or not re.fullmatch(r'[A-Za-z0-9_-]{8,128}', body['client_id'])
                or body['redirect_uri'] != f'shop.{shop_id}.degenrewards://signin/callback'):
            return denied(401)
        challenge = unseal(key, CHALLENGE, 600, body['challenge'])
        if not challenge:
            return denied(401)
        if not schema_ready(engine, include_customer=True) or not program_available():
            return denied(503)
        shop = settings.loyalty_shop_domain
        try:
            with httpx.Client(timeout=8) as client:
                endpoint = discovery(client, 'openid-configuration', 'token_endpoint')
                result = client.post(endpoint, data={
                    'grant_type': 'authorization_code', 'code': body['code'], 'client_id': body['client_id'],
                    'code_verifier': body['code_verifier'], 'redirect_uri': body['redirect_uri']})
                if result.status_code == 400:
                    return denied(401)
                result.raise_for_status()
                tokens = result.json()
                access = tokens['access_token']
                lifetime = int(tokens['expires_in'])
                if not isinstance(access, str) or not re.fullmatch(r'[!-~]{1,8192}', access) or lifetime <= 0:
                    raise ValueError('invalid token response')
                customer = identify(client, access)
        except (httpx.HTTPError, KeyError, TypeError, ValueError, AttributeError) as exc:
            return provider_failure(exc)
        if not pilot_allows(settings, customer):
            return denied(403)
        if not allow_member(customer):
            return denied(429)
        try:
            if customer_account.deletion_pending(engine, shop, customer):
                return denied(409)
            if customer_account.is_closed(engine, shop, customer):
                return denied(410)
            revision = customer_account.revision_for_login(engine, shop, customer, challenge['started'])
        except customer_account.StaleSession:
            return denied(401, 'fresh-login')
        except SQLAlchemyError:
            return denied(503)
        remember(known_tokens, hashlib.sha256(access.encode()).hexdigest(), time.time() + KNOWN_TOKEN_SECONDS)
        reply = {'access_token': access, 'expires_in': lifetime,
                 'rewards_session': seal(key, GRANT, GRANT_TTL_SECONDS, customer=customer, revision=revision)}
        reply.update({k: tokens[k] for k in ('refresh_token', 'id_token') if isinstance(tokens.get(k), str) and tokens[k]})
        return JSONResponse(reply, headers=HEADERS)

    def mobile(request: Request, *, closing=False, erase=False):
        key = mobile_key()
        if key is None:
            return denied(503)
        auth = request.headers.getlist('authorization')
        if not auth and not closing and not erase and request.headers.get('x-rewards-login') == 'start':
            return mobile_challenge(request, key)
        well_formed = not request.url.query and len(auth) == 1 and re.fullmatch(r'Bearer [!-~]{1,8192}', auth[0])
        digest = hashlib.sha256(auth[0][7:].encode()).hexdigest() if well_formed else ''
        if not (digest and remembered(known_tokens, digest)) and not allow_anon(request):
            return denied(429)
        if not well_formed:
            return denied(401)
        try:
            with httpx.Client(timeout=8) as client:
                customer = identify(client, auth[0][7:])
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
            with state_lock:
                known_tokens.pop(digest, None)
            return provider_failure(exc)
        if not pilot_allows(settings, customer):
            return denied(403)
        if not allow_member(customer):
            return denied(429)
        remember(known_tokens, digest, time.time() + KNOWN_TOKEN_SECONDS)
        if not schema_ready(engine, include_customer=True) or not program_available():
            return denied(503)
        shop = settings.loyalty_shop_domain
        try:
            revision = customer_account.session_revision(engine, shop, customer)
            closed = customer_account.is_closed(engine, shop, customer)
            if revision and not closed:
                # Shopify bearers carry no issue time. After a closure, only a
                # sign-in this server witnessed afterward is accepted.
                grants = request.headers.getlist('x-rewards-session')
                grant = unseal(key, GRANT, GRANT_TTL_SECONDS, grants[0]) if len(grants) == 1 else {}
                if grant.get('customer') != customer or grant.get('revision') != revision:
                    return denied(401, 'fresh-login')
            if erase:
                customer_account.close_account(engine, shop, customer, request_deletion=True,
                                               expected_revision=revision)
                return JSONResponse({'deletion_requested': True}, status_code=202, headers=HEADERS)
            if closed:
                if customer_account.deletion_pending(engine, shop, customer):
                    return denied(409)
                return denied(410)
            if closing:
                customer_account.close_account(engine, shop, customer, expected_revision=revision)
                return JSONResponse({}, headers=HEADERS)
            data = dashboard(customer)
            data.update(capabilities(redemption_ready=data.pop('redemption_ready')))
            held = data['snapshot']['needs_review'] or data['snapshot']['updates_pending']
            if not held:
                try:
                    data['adventure'] = adventure.collection(engine, shop, customer, receipts)
                except (SQLAlchemyError, ZoneInfoNotFoundError, ValueError, OverflowError) as exc:
                    logging.getLogger(__name__).warning('Rewards binder unavailable (%s)', type(exc).__name__)
                    data['adventure'] = None
            data['push_available'] = False
            data['member_key'] = member_key(customer)
            data['identification_only'] = False
            if held:
                data['redemption_available'] = data['wallet_available'] = False
            if data['scan_available']:
                try:
                    code = customer_account.issue_member_code_if_open(
                        engine, settings, shop, customer, identification_only=held, expected_revision=revision)
                except customer_account.IdentificationBlocked:
                    data['scan_available'] = False
                else:
                    if code is None:
                        return denied(410)
                    data['identification_only'] = held
                    data['native_card'] = base64.b64encode(qr_png(code)).decode('ascii')
            if customer_account.session_revision(engine, shop, customer) != revision:
                return denied(410)
            return JSONResponse(jsonable_encoder(data), headers=HEADERS)
        except customer_account.StaleSession:
            return denied(401, 'fresh-login')
        except (OSError, SQLAlchemyError, ValueError):
            return denied(503)

    @router.get('/mobile')
    def mobile_dashboard(request: Request):
        return mobile(request)

    # Shares the dashboard path, which is already allowed through the edge proxy.
    @router.post('/mobile')
    async def mobile_sign_in(request: Request):
        from starlette.concurrency import run_in_threadpool
        raw = bytearray()
        async for chunk in request.stream():
            raw.extend(chunk)
            if len(raw) > 8192:
                break
        return await run_in_threadpool(mobile_login, request, bytes(raw))

    @router.post('/mobile/delete')
    def mobile_close(request: Request):
        confirmation = request.headers.getlist('x-confirm-closure')
        if confirmation == ['request-rewards-deletion']:
            return mobile(request, erase=True)
        if confirmation != ['close-rewards-account']:
            return JSONResponse({}, status_code=400, headers=HEADERS)
        return mobile(request, closing=True)

    @router.get('/')
    def home(request: Request):
        # Stable, signed-out support links on the existing public rewards path.
        # Never render a session, profile, sign-in state or customer ID here.
        info = request.query_params.get('info')
        if info in ('privacy', 'delete', 'support'):
            return HTMLResponse(
                views.get_template('rewards_information.html').render(info=info),
                headers=HEADERS,
            )
        key = cipher()
        if key is None:
            return unavailable()
        customer = read_cookie(request, key, SESSION, 3600).get('customer')
        if not customer:
            return page(choices=reward_choices(0))
        if not allow_member(customer):
            return too_many()
        if not schema_ready(engine, include_customer=True):
            return unavailable()
        try:
            if customer_account.is_closed(engine, settings.loyalty_shop_domain, customer):
                if customer_account.deletion_pending(engine, settings.loyalty_shop_domain, customer):
                    return page(409, error='Account deletion requested. Access is closed. We aim to complete deletion within 30 days of your request and will email you when done.')
                return page(
                    410,
                    closed_account=True,
                    error='This rewards web account is closed. Reopen access below or ask at the register.',
                )
            return page(**dashboard(customer))
        except (SQLAlchemyError, ValueError):
            return unavailable()

    @router.get('/login')
    def login(request: Request):
        key = cipher()
        if key is None:
            return unavailable()
        if not allow_anon(request):
            return too_many()
        if not program_available():
            return unavailable()
        state = secrets.token_urlsafe(32)
        verifier = secrets.token_urlsafe(64)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
        try:
            with httpx.Client(timeout=8) as client:
                endpoint = discovery(client, 'openid-configuration', 'authorization_endpoint')
        except (httpx.HTTPError, KeyError, ValueError):
            return unavailable()
        args = {
            'client_id': settings.loyalty_customer_client_id,
            'response_type': 'code',
            'redirect_uri': callback_url(),
            'scope': 'openid customer-account-api:full',
            'state': state,
            'code_challenge': challenge,
            'code_challenge_method': 'S256',
            'prompt': 'login',
        }
        try:
            started = customer_account.closure_count(engine, settings.loyalty_shop_domain)
        except SQLAlchemyError:
            return unavailable()
        response = redirect(endpoint + '?' + urlencode(args))
        set_cookie(response, key, FLOW, 600, state=state, verifier=verifier, started=started)
        return response

    @router.get('/callback')
    def callback(request: Request, state: str = '', code: str = ''):
        key = cipher()
        if key is None:
            return unavailable()
        if not allow_anon(request):
            return too_many()
        if not program_available():
            return unavailable()
        flow = read_cookie(request, key, FLOW, 600)
        if (not code or len(code) > 4096 or not flow or not state.isascii()
                or not secrets.compare_digest(flow['state'], state)):
            return page(401, error='Sign-in expired. Please sign in again.', retry=True)
        try:
            with httpx.Client(timeout=8) as client:
                endpoint = discovery(client, 'openid-configuration', 'token_endpoint')
                token = client.post(endpoint, data={
                    'grant_type': 'authorization_code',
                    'code': code,
                    'client_id': settings.loyalty_customer_client_id,
                    'code_verifier': flow['verifier'],
                    'redirect_uri': callback_url(),
                })
                token.raise_for_status()
                auth = token.json()
                customer = identify(client, auth['access_token'])
                age = min(3600, int(auth['expires_in']))
                if age <= 0:
                    raise ValueError('expired')
        except (httpx.HTTPError, KeyError, TypeError, ValueError):
            return page(401, error='We could not complete sign-in. Try again.', retry=True)
        if not pilot_allows(settings, customer):
            response = page(403, retry=True, error='Rewards access is currently limited to pilot participants. Sign in with your invited email. If you usually give a phone number, ask staff to check the existing profile before creating another.')
            response.delete_cookie(FLOW, secure=True, httponly=True)
            response.delete_cookie(SESSION, secure=True, httponly=True)
            return response
        try:
            revision = customer_account.revision_for_login(
                engine, settings.loyalty_shop_domain, customer, flow.get('started'))
        except customer_account.StaleSession:
            return page(401, error='Sign-in expired. Please sign in again.', retry=True)
        except SQLAlchemyError:
            return unavailable()
        response = redirect(ROOT + '/')
        set_cookie(response, key, SESSION, age, customer=customer, revision=revision, sid=secrets.token_urlsafe(12))
        response.delete_cookie(FLOW, secure=True, httponly=True)
        return response

    @router.get('/card.png')
    def card(request: Request):
        key = cipher()
        session = read_cookie(request, key, SESSION, 3600) if key else {}
        customer = session.get('customer')
        if not customer or member_codes.gates(settings):
            return Response(status_code=403, headers=HEADERS)
        if not allow_member(customer):
            return Response(status_code=429, headers=HEADERS)
        if not schema_ready(engine, include_customer=True):
            return Response(status_code=503, headers=HEADERS)
        try:
            # A cached profile is not sufficient to authorize a fresh QR.
            snapshot, _ = member_balance(customer)
            if snapshot['needs_review']:
                return Response(status_code=403, headers=HEADERS)
            code = customer_account.issue_member_code_if_open(
                engine, settings, settings.loyalty_shop_domain, customer,
                identification_only=snapshot['updates_pending'],
                expected_revision=session.get('revision', 0),
            )
            if code is None:
                return Response(status_code=403, headers=HEADERS)
            return Response(qr_png(code), media_type='image/png', headers=HEADERS)
        except customer_account.IdentificationBlocked:
            return Response(status_code=403, headers=HEADERS)
        except member_codes.MemberCodeError as exc:
            return Response(status_code=403 if str(exc) == 'member_access_blocked' else 503, headers=HEADERS)
        except (OSError, SQLAlchemyError, ValueError):
            return Response(status_code=503, headers=HEADERS)

    @router.post('/logout')
    def logout(request: Request):
        key = cipher()
        if key is None:
            return unavailable()
        if not valid_origin(request):
            return Response(status_code=403, headers=HEADERS)
        session = read_cookie(request, key, SESSION, 3600)
        if session.get('sid'):
            remember(signed_out, session['sid'], session['expires_at'])
        response = redirect(ROOT + '/')
        response.delete_cookie(SESSION, secure=True, httponly=True)
        response.delete_cookie(FLOW, secure=True, httponly=True)
        return response

    @router.post('/delete')
    def delete_account(request: Request):
        key = cipher()
        if key is None:
            return unavailable()
        if not valid_origin(request):
            return Response(status_code=403, headers=HEADERS)
        session = read_cookie(request, key, SESSION, 3600)
        customer = session.get('customer')
        if not customer:
            return Response(status_code=401, headers=HEADERS)
        if not allow_member(customer):
            return too_many()
        if not schema_ready(engine, include_customer=True):
            return unavailable()
        actions = request.query_params.getlist('action')
        if actions and actions != ['request-deletion']:
            return Response(status_code=400, headers=HEADERS)
        erase = bool(actions)
        try:
            customer_account.close_account(engine, settings.loyalty_shop_domain, customer, request_deletion=erase,
                                           expected_revision=session.get('revision', 0))
        except customer_account.StaleSession:
            return Response(status_code=401, headers=HEADERS)
        except (SQLAlchemyError, ValueError):
            return unavailable()
        response = page(
            error='Account deletion requested. Access is closed. We aim to complete deletion within 30 days of your request and will email you when done.' if erase else
                  'Your rewards web account is closed and your member QR code and wallet cards have been revoked.',
        )
        response.delete_cookie(SESSION, secure=True, httponly=True)
        return response

    @router.post('/reopen')
    def reopen_account(request: Request):
        key = cipher()
        if key is None:
            return unavailable()
        if not valid_origin(request):
            return Response(status_code=403, headers=HEADERS)
        session = read_cookie(request, key, SESSION, 3600)
        customer = session.get('customer')
        if not customer:
            return Response(status_code=401, headers=HEADERS)
        if not allow_member(customer):
            return too_many()
        if not schema_ready(engine, include_customer=True):
            return unavailable()
        try:
            customer_account.reopen_account(engine, settings.loyalty_shop_domain, customer,
                                            expected_revision=session.get('revision', 0))
        except customer_account.StaleSession:
            return Response(status_code=401, headers=HEADERS)
        except ValueError as exc:
            if str(exc) == 'deletion_pending':
                return page(409, error='Account deletion requested. Access is closed while your request is pending.')
            return unavailable()
        except SQLAlchemyError:
            return unavailable()
        return redirect(ROOT + '/')

    return router
