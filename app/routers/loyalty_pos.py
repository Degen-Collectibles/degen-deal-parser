"""Read-only POS bearer endpoint; deliberately independent of Ops cookie auth."""
import logging
import re
import threading
import time

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from fastapi.routing import APIRoute
from sqlalchemy.exc import SQLAlchemyError

from ..loyalty.pos_auth import POSAccess, AuthenticationRequired
from ..loyalty.queries import ledger_snapshot, SnapshotChanged
from ..loyalty.config import pilot_allows, pilot_matches_program, posting_gates
from ..loyalty.schema import schema_ready
from ..loyalty.member_codes import discounts_available

log = logging.getLogger(__name__)


SHOPIFY_ORIGINS = {'https://cdn.shopify.com', 'https://extensions.shopifycdn.com'}


class POSRoute(APIRoute):
    def get_route_handler(self):
        original = super().get_route_handler()
        async def handler(request):
            response = await original(request)
            origin = request.headers.get('origin')
            if origin in SHOPIFY_ORIGINS:
                response.headers['Access-Control-Allow-Origin'] = origin
                response.headers['Vary'] = 'Origin'
            return response
        return handler


class ReadBudget:
    """Bounded per-process global and session budgets; no DB/customer writes.

    Multi-process deployment also needs a reviewed aggregate ingress limit.
    Unauthenticated traffic has its own budget, so it cannot starve staff.
    """
    def __init__(self):
        self.lock = threading.Lock()
        self.started = time.monotonic()
        self.total = 0
        self.sessions = {}
        self._anonymous = None

    @property
    def anonymous(self):
        if self._anonymous is None:
            self._anonymous = ReadBudget()
        return self._anonymous

    def reject(self, maximum):
        """Charge a failed authentication. False once the anonymous budget is spent."""
        return self.anonymous.allow(maximum)

    def allow(self, maximum, session=None):
        with self.lock:
            now = time.monotonic()
            if now - self.started >= 60:
                self.started = now; self.total = 0; self.sessions.clear()
            if session is None:
                if self.total >= maximum:return False
                self.total += 1
            else:
                if self.sessions.get(session,0) >= maximum:return False
                if session not in self.sessions and len(self.sessions) >= 4096:return False
                self.sessions[session] = self.sessions.get(session,0)+1
            return True


def build_router(engine, settings):
    router = APIRouter(route_class=POSRoute)
    budget = ReadBudget()

    def error(code, status):
        headers = {'Cache-Control':'no-store'}
        if status == 401:headers['WWW-Authenticate'] = 'Bearer'
        if status == 429:headers['Retry-After'] = '60'
        return JSONResponse({'error':code}, status_code=status, headers=headers)

    @router.options('/api/loyalty/pos/customers/{customer_id}', include_in_schema=False)
    async def preflight(request: Request, customer_id: str):
        try:POSAccess.from_settings(settings)
        except ValueError:return error('pos_read_unavailable',503)
        # No shared limit here: preflights carry no credentials and do no I/O.
        if sum(len(k)+len(v) for k,v in request.scope['headers']) > 8192 or len(request.url.path) > 200:
            return error('request_too_large',431)
        requested = {h.strip().lower() for h in request.headers.get('access-control-request-headers','').split(',') if h.strip()}
        if (request.headers.get('origin') not in SHOPIFY_ORIGINS
                or request.headers.get('access-control-request-method') != 'GET'
                or not requested <= {'authorization'}):
            return error('invalid_preflight',403)
        return Response(status_code=204,headers={'Access-Control-Allow-Methods':'GET',
                        'Access-Control-Allow-Headers':'Authorization','Cache-Control':'no-store'})

    @router.get('/api/loyalty/pos/customers/{customer_id}', include_in_schema=False)
    async def customer_points(request: Request, customer_id: str):
        try:
            access = POSAccess.from_settings(settings)
        except ValueError:
            return error('pos_read_unavailable',503)
        headers = request.scope['headers']
        if sum(len(k)+len(v) for k,v in headers) > 8192 or len(request.headers.get('authorization','')) > 4096:
            return error('request_too_large',431)
        if len(request.scope.get('query_string',b'')) > 2048 or len(request.url.path) > 200:
            return error('invalid_request',400)
        try:
            if len(request.headers.getlist('authorization')) != 1:
                raise AuthenticationRequired()
            session = access.authenticate(request.headers.get('authorization'))
        except AuthenticationRequired:
            if not budget.reject(settings.loyalty_pos_total_requests):
                return error('rate_limited',429)
            return error('authentication_required',401)
        if not budget.allow(settings.loyalty_pos_total_requests):
            return error('rate_limited',429)
        if not budget.allow(settings.loyalty_pos_session_requests, session):
            return error('rate_limited',429)
        # A GET must not carry a request body. Do not buffer attacker-controlled bodies.
        if request.headers.get('transfer-encoding') or request.headers.get('content-length','0') != '0':
            return error('invalid_request',400)
        async for chunk in request.stream():
            if chunk:return error('invalid_request',400)
        params = request.query_params
        if any(k not in ('cursor','limit') or len(params.getlist(k)) != 1 for k in params):
            return error('invalid_request',400)
        if not re.fullmatch(r'[1-9][0-9]{0,15}', customer_id) or int(customer_id) > 9007199254740991:
            return error('invalid_request',400)
        if not re.fullmatch(r'[1-9][0-9]?', params.get('limit','25')) or int(params.get('limit','25')) > 25:
            return error('invalid_request',400)
        try:
            cursor = access.decode_cursor(params['cursor'], customer_id) if 'cursor' in params else None
        except ValueError:
            return error('invalid_cursor',400)
        try:
            # SQL work is synchronous: keep the ASGI loop free for request bounds.
            from starlette.concurrency import run_in_threadpool
            def query():
                if not schema_ready(engine):return None
                # Staff history remains readable even if no benefits can be issued.
                participant = pilot_allows(settings, customer_id) and pilot_matches_program(engine, settings)
                snap, nxt = ledger_snapshot(engine, access.shop, customer_id, limit=int(params.get('limit','25')), cursor=cursor)
                from ..loyalty.levels import LevelEvidenceError, customer_level, levels_gates, levels_start_at
                if participant and not levels_gates(settings) and not snap['needs_review'] and not snap['updates_pending']:
                    try:
                        if discounts_available(engine, access.shop, customer_id):
                            snap['level'] = customer_level(engine, access.shop, customer_id, start_at=levels_start_at(settings))
                    except SQLAlchemyError:
                        log.warning('loyalty benefit checks unavailable; omitting level')
                    except LevelEvidenceError:
                        log.warning('loyalty level evidence invalid; omitting level')
                return snap, nxt, participant
            snapshot = await run_in_threadpool(query)
            if snapshot is None:return error('pos_read_unavailable',503)
            payload, next_page, participant = snapshot
        except SnapshotChanged:
            return error('refresh_required',409)
        except SQLAlchemyError:
            log.warning('loyalty POS read unavailable')
            return error('pos_read_unavailable',503)
        payload['next_cursor'] = access.encode_cursor(next_page) if next_page else None
        from ..loyalty.reward_policy import redemption_gates
        payload['rewards_available'] = participant and not bool(redemption_gates(settings, issuing=False))
        if 'level' in payload:
            payload['level_discount_available'] = payload['level']['percent'] > 0
        from ..loyalty.wallet import gates as wallet_gates
        payload['wallet_card_available'] = participant and not bool(wallet_gates(settings))
        payload['posting_paused'] = not participant or bool(posting_gates(settings))
        return JSONResponse(payload, headers={'Cache-Control':'no-store'})

    @router.options('/api/loyalty/pos/customers/{customer_id}/level-discount', include_in_schema=False)
    async def level_discount_preflight(request: Request, customer_id: str):
        from ..loyalty.levels import levels_gates
        if levels_gates(settings):
            return error('level_discount_unavailable', 503)
        try:POSAccess.from_settings(settings)
        except ValueError:return error('level_discount_unavailable', 503)
        # No shared limit here: preflights carry no credentials and do no I/O.
        if sum(len(k) + len(v) for k, v in request.scope['headers']) > 8192 or len(request.url.path) > 200:
            return error('request_too_large', 431)
        requested = {h.strip().lower() for h in request.headers.get('access-control-request-headers', '').split(',') if h.strip()}
        if (request.headers.get('origin') not in SHOPIFY_ORIGINS
                or request.headers.get('access-control-request-method') != 'POST'
                or not requested <= {'authorization', 'content-type'}):
            return error('invalid_preflight', 403)
        return Response(status_code=204, headers={'Access-Control-Allow-Methods': 'POST',
                        'Access-Control-Allow-Headers': 'Authorization, Content-Type', 'Cache-Control': 'no-store'})

    @router.post('/api/loyalty/pos/customers/{customer_id}/level-discount', include_in_schema=False)
    async def authorize_level_discount_route(request: Request, customer_id: str):
        from ..loyalty.levels import LevelDiscountBlocked, LevelEvidenceError, authorize_level_discount, levels_gates
        if levels_gates(settings):
            return error('level_discount_unavailable', 503)
        try:
            access = POSAccess.from_settings(settings)
        except ValueError:
            return error('level_discount_unavailable', 503)
        if sum(len(k) + len(v) for k, v in request.scope['headers']) > 8192 or len(request.headers.get('authorization', '')) > 4096:
            return error('request_too_large', 431)
        if len(request.url.path) > 200 or len(request.scope.get('query_string', b'')) > 0:
            return error('invalid_request', 400)
        try:
            if len(request.headers.getlist('authorization')) != 1:
                raise AuthenticationRequired()
            session_hash = access.authenticate(request.headers.get('authorization'))
        except AuthenticationRequired:
            if not budget.reject(settings.loyalty_pos_total_requests):
                return error('rate_limited', 429)
            return error('authentication_required', 401)
        if not budget.allow(settings.loyalty_pos_total_requests):
            return error('rate_limited', 429)
        if not budget.allow(settings.loyalty_pos_session_requests, session_hash):
            return error('rate_limited', 429)
        origin = request.headers.get('origin')
        if origin and origin not in SHOPIFY_ORIGINS:
            return error('invalid_origin', 403)
        if not re.fullmatch(r'[1-9][0-9]{0,15}', customer_id) or int(customer_id) > 9007199254740991:
            return error('invalid_request', 400)
        ctype = (request.headers.get('content-type') or '').split(';', 1)[0].strip().lower()
        if ctype != 'application/json':
            return error('invalid_request', 400)
        chunks = []
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > 512:
                return error('invalid_request', 400)
            chunks.append(chunk)
        try:
            import json as _json
            body = _json.loads(b''.join(chunks).decode('utf-8'))
            if not isinstance(body, dict) or set(body) != {'line_count', 'level_name', 'discount_bps'}:
                raise ValueError()
            line_count = body['line_count']
            level_name = body['level_name']
            discount_bps = body['discount_bps']
            if (isinstance(line_count, bool) or not isinstance(line_count, int) or not 1 <= line_count <= 100
                    or not isinstance(level_name, str) or not 1 <= len(level_name) <= 20
                    or isinstance(discount_bps, bool) or not isinstance(discount_bps, int) or not 1 <= discount_bps <= 1000):
                raise ValueError()
        except (UnicodeDecodeError, ValueError):
            return error('invalid_request', 400)
        try:
            from starlette.concurrency import run_in_threadpool

            def work():
                if not schema_ready(engine):
                    return ('unavailable', None)
                def reauthorize():
                    fresh = POSAccess.from_settings(settings)
                    if fresh != access or fresh.authenticate(request.headers.get('authorization')) != session_hash:
                        raise AuthenticationRequired()

                audit_id, level = authorize_level_discount(
                    engine, settings, access.shop, customer_id, session_hash,
                    expected_level_name=level_name, expected_discount_bps=discount_bps, line_count=line_count,
                    reauthorize=reauthorize,
                )
                return ('ok', {'customer_id': customer_id, 'level': level,
                               'level_discount_available': True, 'audit_id': audit_id})

            status_kind, data = await run_in_threadpool(work)
        except AuthenticationRequired:
            return error('authentication_required', 401)
        except LevelDiscountBlocked:
            return error('level_discount_unavailable', 409)
        except (SQLAlchemyError, LevelEvidenceError, ValueError):
            log.warning('loyalty level discount authorization unavailable')
            return error('level_discount_unavailable', 503)
        if status_kind == 'unavailable':
            return error('level_discount_unavailable', 503)
        return JSONResponse(data, headers={'Cache-Control': 'no-store'})

    return router
