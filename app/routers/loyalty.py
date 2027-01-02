"""Internal Ops balances/history/exceptions; no public or Shopify write surface."""
from datetime import timedelta
import json
import re
from uuid import uuid4
from fastapi import APIRouter,Form,HTTPException,Query,Request
from fastapi.responses import RedirectResponse
from sqlalchemy import func
from sqlmodel import Session,select
from ..auth import has_permission
from ..config import get_settings
from ..csrf import CSRFProtectedRoute
from ..db import engine
from ..models import AuditLog, User
from ..loyalty.config import posting_gates,processing_gates,policy_from_settings
from ..loyalty.domain import Review,gid,fingerprint
from ..loyalty.models import LoyaltyAccount,LoyaltyEntitlement,LoyaltyInbox,LoyaltyLedger,LoyaltyReconciliation
from ..loyalty.schema import schema_ready
from ..loyalty.service import Store
from ..loyalty import ops, review
from ..loyalty.models import LoyaltyRedemption, RewardsDeletionRequest, now_utc
from ..loyalty.redemption import Redemptions, RedemptionError, conflict_details, conflict_hash, fully_refunded
from .. import shared

settings=get_settings()
store=Store(engine)
router=APIRouter(route_class=CSRFProtectedRoute)


def authorize(session,request,permission):
    # Resolve against the current DB row on EVERY request, including revoked or
    # stale cookie sessions; do not trust a cached role or legacy role ranking.
    data=request.scope.get('session') or {}
    uid=data.get('user_id')
    user=session.get(User,uid) if type(uid) is int else None
    if (not user or not user.is_active or shared._password_session_is_stale(user,data)
        or shared._session_invalidation_is_stale(user,data)):
        raise HTTPException(401,'authentication_required')
    if not has_permission(session,user,permission):raise HTTPException(403,'permission_denied')
    request.state.current_user=user
    return user


def auth(request,permission):
    with Session(store.engine) as session:return authorize(session,request,permission)


LABELS={
    'eligible':'Points posted','shadow':'Calculated · posting paused','pending':'Awaiting update',
    'review':'Needs review','excluded':'Not eligible','queued':'Waiting','processing':'Checking','done':'Checked',
    'calculated':'Eligible POS purchase','earned':'Purchase points','refund':'Refund adjustment',
    'customer_unattached':'Attach an existing customer in Shopify POS',
    'awaiting_canonical':'Waiting for Shopify verification',
    'attachment_outside_window':'Attachment timing needs verification',
    'attachment_timing_unverified':'Attachment timing needs verification',
    'verified_attachment_awaiting_canonical':'Attachment verified; waiting for Shopify check',
    'identity_reassignment':'Customer changed; administrator review required',
    'identity_merge_review':'Customer merge needs administrator review',
    'manual_correction_hold':'Administrator correction; further changes paused',
    'edit_or_exchange_review':'Edited order or exchange needs review',
    'payment_unverified':'Waiting for confirmed payment',
    'channel_excluded':'Online purchases are excluded','prelaunch':'Purchase predates launch',
    'location_excluded':'Store location is outside this program',
    'refund_allocation_unverified':'Refund details need administrator review',
    'review_resolved':'Review resolved by an administrator',
    'resolved_review_changed':'Order changed after its review was resolved; check it again',
    'identity_hold_released':'Customer merge hold released by an administrator',
    'reward_exception_manual_hold':'Reward refund exception; order points need review',
    'earning_refund_review':'Refunded reward is waiting on this order\'s points review',
    'reward_discount_conflict':'Reward was combined with another discount or the code did not match',
    'order_identity_mismatch':'Order belongs to a different customer or is a test order',
    'multiple_reward_orders_review':'More than one order matched this reward',
    'administrator_override_forfeit':'Administrator charged the points for this reward',
    'administrator_override_release':'Administrator returned the held points for this reward',
    'reconciliation_fetch_failed':'Could not reach Shopify',
    'older_order_access_unverified':'Access to orders older than 60 days is not verified',
}

LIMITS={
    'identity':'The customer on this order changed. It can only be closed with 0 points, and it stays linked to the original customer.',
    'never_awarded':'This order never earned points. Closing it confirms the order earns nothing. Points cannot be added here.',
    'no_evidence':'There are no usable Shopify details for this order, so it can only be closed with 0 points. To keep points, queue a fresh Shopify check first.',
    'outdated_evidence':'Shopify reported a newer change or refund than the details saved here. Queue a fresh Shopify check to keep points, or close the order with 0 points.',
    'reward_restored':'The reward used on this order was refunded, so the order must be closed with 0 points.',
    'outside_pilot':'This customer is outside the rewards pilot for this order, so it can only be closed with 0 points.',
}


def scan_alert(scan,processing,now):
    if not processing or scan is None:return None
    if scan.status=='review':return 'review'
    if scan.completed_through and now-scan.completed_through>timedelta(hours=1):return 'stale'
    return None


def display_reason(value):
    return LABELS.get(value,(value or 'Awaiting update').replace('_',' ').capitalize())


@router.get('/loyalty')
def loyalty_page(request:Request,customer_id:str=Query(default='',max_length=100),order_id:str=Query(default='',max_length=100),page:int=Query(default=0,ge=0,le=100000)):
    user=auth(request,'ops.loyalty.view')
    try:
        customer=gid('Customer',customer_id) if customer_id else None
        order=gid('Order',order_id) if order_id else None
    except Review:raise HTTPException(400,'use_shopify_customer_or_order_id') from None
    ready=schema_ready(store.engine)
    history_orders={};rows=[];history=[];inbox=[];scan=None;balance=None;counts=[];can_correct=False;can_replay=False;rewards=[]
    deletion_requests=[];resolutions={};holds=[];alert=None;alert_scan=None
    if ready:
        with Session(store.engine) as s:
            can_correct=has_permission(s,user,'admin.loyalty.correct');can_replay=has_permission(s,user,'admin.loyalty.reconcile')
            if can_correct and schema_ready(store.engine, include_customer=True):
                pending = select(RewardsDeletionRequest).where(
                    RewardsDeletionRequest.shop == settings.loyalty_shop_domain)
                if customer:
                    pending = pending.where(RewardsDeletionRequest.customer == customer.rsplit('/', 1)[-1])
                deletion_requests = s.exec(pending.order_by(
                    RewardsDeletionRequest.requested_at, RewardsDeletionRequest.id
                ).offset(page * 50).limit(50)).all()
            if can_correct or can_replay:
                reward_query=select(LoyaltyRedemption).where(LoyaltyRedemption.shop==settings.loyalty_shop_domain)
                if customer:reward_query=reward_query.where(LoyaltyRedemption.customer_id==customer)
                if order:reward_query=reward_query.where(LoyaltyRedemption.order_id==order)
                rewards=s.exec(reward_query.order_by(LoyaltyRedemption.id.desc()).offset(page*50).limit(50)).all()
            query=select(LoyaltyEntitlement).where(LoyaltyEntitlement.shop==settings.loyalty_shop_domain)
            if customer:query=query.where(LoyaltyEntitlement.customer_id==customer)
            if order:query=query.where(LoyaltyEntitlement.order_id==order)
            rows=s.exec(query.order_by(LoyaltyEntitlement.id.desc()).offset(page*50).limit(50)).all()
            ledger=select(LoyaltyLedger).where(LoyaltyLedger.shop==settings.loyalty_shop_domain)
            if customer:
                ledger=ledger.join(LoyaltyAccount,LoyaltyAccount.id==LoyaltyLedger.account_id).where(LoyaltyAccount.customer_id==customer)
                balance=store.balance(settings.loyalty_shop_domain,customer)
            if order:
                ledger=ledger.join(LoyaltyEntitlement,LoyaltyEntitlement.id==LoyaltyLedger.entitlement_id).where(LoyaltyEntitlement.order_id==order)
            history=s.exec(ledger.order_by(LoyaltyLedger.id.desc()).offset(page*50).limit(50)).all()
            history_orders=dict(s.exec(select(LoyaltyEntitlement.id,LoyaltyEntitlement.order_id).where(
                LoyaltyEntitlement.shop==settings.loyalty_shop_domain,LoyaltyEntitlement.id.in_([e.entitlement_id for e in history]))).all())
            counts=s.exec(select(LoyaltyEntitlement.status,func.count()).where(LoyaltyEntitlement.shop==settings.loyalty_shop_domain).group_by(LoyaltyEntitlement.status)).all()
            if can_replay:
                inbox=s.exec(select(LoyaltyInbox).where(LoyaltyInbox.shop==settings.loyalty_shop_domain,LoyaltyInbox.status.in_(['queued','processing','review'])).order_by(LoyaltyInbox.received_at).limit(50)).all()
                scan=s.exec(select(LoyaltyReconciliation).where(LoyaltyReconciliation.shop==settings.loyalty_shop_domain)).first()
            if can_correct or can_replay:
                alert_scan=scan if can_replay else s.exec(select(LoyaltyReconciliation).where(LoyaltyReconciliation.shop==settings.loyalty_shop_domain)).first()
                alert=scan_alert(alert_scan,settings.loyalty_processing_enabled,now_utc())
            if can_correct:
                try:policy=policy_from_settings(settings)
                except (ValueError,AttributeError):policy=None
                resolutions={row.id:review.page_options(s,row,policy) for row in rows if row.status=='review' or row.identity_hold}
                if not order:holds=review.held_accounts(s,settings.loyalty_shop_domain,customer)
    gates=list(dict.fromkeys(posting_gates(settings)+([] if ready else ['schema_not_ready'])))
    response=shared.templates.TemplateResponse(request=request,name='loyalty.html',context=dict(request=request,current_user=user,title='POS loyalty',
        deletion_requests=deletion_requests,as_of=now_utc(),rows=rows,history=history,history_orders=history_orders,inbox=inbox,scan=scan,balance=balance,counts=counts,customer_id=customer_id,order_id=order_id,
        page=page,gates=gates,receiving=settings.loyalty_receiving_enabled,processing=settings.loyalty_processing_enabled,posting=settings.loyalty_posting_enabled,
        can_correct=can_correct,can_replay=can_replay,diagnostics=can_correct or can_replay,rewards=rewards,
        evidence_hashes={row.id:fingerprint(json.loads(row.observed_evidence_json)) for row in rows} if can_correct else {},
        resolutions=resolutions,limits=LIMITS,holds=holds,scan_alert=alert,alert_scan=alert_scan,
        conflict_details=conflict_details,conflict_hash=conflict_hash,fully_refunded=fully_refunded,
        reward_observation_hash=lambda reward:fingerprint(json.loads(reward.observed_order_json)),
        reward_evidence_hash=lambda reward:fingerprint(json.loads(reward.evidence_json)),
        display_reason=display_reason,display_id=lambda value:value.rsplit('/',1)[-1] if value else 'Unattached',
        display_money=lambda value:f'${value//100:,}.{value%100:02d}',request_key=uuid4().hex,shop=settings.loyalty_shop_domain))
    response.headers['Cache-Control']='no-store';return response


@router.post('/loyalty/rewards/release')
def release_reward(request:Request,redemption_id:int=Form(gt=0),reference:str=Form(max_length=80),
                   registers_verified:str=Form(max_length=3)):
    auth(request,'admin.loyalty.correct')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    if registers_verified!='yes':raise HTTPException(400,'register_verification_required')
    try:
        Redemptions(store).release_reviewed(settings.loyalty_shop_domain,redemption_id,reference,
            lambda s,p:authorize(s,request,p))
    except ValueError:raise HTTPException(409,'reward_review_conflict') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/rewards/resolve')
def resolve_reward(request:Request,redemption_id:int=Form(gt=0),reference:str=Form(max_length=80),
                   debit_verified:str=Form(max_length=3),evidence_hash:str=Form(min_length=64,max_length=64)):
    auth(request,'admin.loyalty.correct')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    if debit_verified!='yes':raise HTTPException(400,'debit_verification_required')
    try:
        Redemptions(store).resolve_reviewed(settings.loyalty_shop_domain,redemption_id,reference,
            lambda s,p:authorize(s,request,p),expected_hash=evidence_hash)
    except ValueError:raise HTTPException(409,'reward_review_conflict') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/rewards/adjudicate')
def adjudicate_reward(request:Request,redemption_id:int=Form(gt=0),reference:str=Form(max_length=80),
                      evidence_hash:str=Form(min_length=64,max_length=64),decision:str=Form(max_length=10),
                      exception_verified:str=Form(max_length=3)):
    auth(request,'admin.loyalty.correct')
    if posting_gates(settings) or not schema_ready(store.engine):raise HTTPException(503,'loyalty_posting_not_ready')
    if exception_verified!='yes':raise HTTPException(400,'reward_verification_required')
    try:
        Redemptions(store,posting_allowed=lambda:not posting_gates(settings),
            policy_getter=lambda:policy_from_settings(settings)).adjudicate_reviewed(
                settings.loyalty_shop_domain,redemption_id,evidence_hash,decision,reference,
                lambda s,p:authorize(s,request,p))
    except ValueError:raise HTTPException(409,'reward_review_conflict') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/rewards/override')
def override_reward(request:Request,redemption_id:int=Form(gt=0),reference:str=Form(max_length=80),
                    evidence_hash:str=Form(min_length=64,max_length=64),decision:str=Form(max_length=10),
                    override_verified:str=Form(default='',max_length=3)):
    auth(request,'admin.loyalty.correct')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    if decision=='forfeit' and posting_gates(settings):raise HTTPException(503,'loyalty_posting_not_ready')
    if override_verified!='yes':raise HTTPException(400,'reward_verification_required')
    try:
        Redemptions(store,posting_allowed=lambda:not posting_gates(settings),
            policy_getter=lambda:policy_from_settings(settings)).override_conflict(
                settings.loyalty_shop_domain,redemption_id,evidence_hash,decision,reference,
                lambda s,p:authorize(s,request,p))
    except ValueError:raise HTTPException(409,'reward_review_conflict') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/rewards/retry')
def retry_reward(request:Request,redemption_id:int=Form(gt=0),reference:str=Form(max_length=80)):
    auth(request,'admin.loyalty.reconcile')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    try:
        Redemptions(store).retry_reviewed(settings.loyalty_shop_domain,redemption_id,reference,
            lambda s,p:authorize(s,request,p))
    except ValueError:raise HTTPException(409,'reward_review_conflict') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/replay')
def replay_orders(request:Request,ids:str=Form(max_length=300),request_key:str=Form(max_length=80)):
    auth(request,'admin.loyalty.reconcile')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    try:
        if not re.fullmatch(r'[0-9]+(?:,[0-9]+){0,24}',ids):raise ValueError()
        ops.replay(store,settings.loyalty_shop_domain,[int(v) for v in ids.split(',')],request_key,lambda s,p:authorize(s,request,p))
    except ValueError:raise HTTPException(400,'invalid_replay_request') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/deletion-completed')
def record_completed_deletion(request: Request, request_id: int = Form(gt=0),
                              received: str = Form(max_length=40), confirmed: str = Form(),
                              reference: str = Form(pattern=r'^[A-Za-z0-9_-]{1,80}$')):
    """Record manual fulfillment only. This action never deletes customer data or sends mail."""
    auth(request, 'admin.loyalty.correct')
    if confirmed != 'fulfilled':
        raise HTTPException(400, 'manual_confirmation_required')
    shop = settings.loyalty_shop_domain
    if not shop or not schema_ready(store.engine, include_customer=True):
        raise HTTPException(503, 'customer_schema_unavailable')

    def complete(session):
        actor = authorize(session, request, 'admin.loyalty.correct')
        item = session.exec(select(RewardsDeletionRequest).where(
            RewardsDeletionRequest.shop == shop, RewardsDeletionRequest.id == request_id
        ).with_for_update()).first()
        if not item or item.requested_at.isoformat() != received:
            raise HTTPException(409, 'deletion_request_changed')
        session.add(AuditLog(actor_user_id=actor.id, action='loyalty.deletion_completed',
            resource_key='admin.loyalty.correct', details_json=json.dumps({
                'shop': shop, 'request_id': request_id, 'received': received, 'reference': reference,
                'customer': item.customer, 'manual_erasure_and_email_confirmed': True})))
        session.delete(item)  # Only the resolved queue entry. Access stays closed.
    store.transaction(complete)
    return RedirectResponse('/loyalty', status_code=303)


@router.post('/loyalty/correct')
def correct_order(request:Request,entitlement_id:int=Form(gt=0),expected_revision:int=Form(ge=0),target_points:int=Form(ge=0),
                  request_key:str=Form(max_length=80),reason:str=Form(max_length=40),reference:str=Form(max_length=80)):
    auth(request,'admin.loyalty.correct')
    if posting_gates(settings) or not schema_ready(store.engine):raise HTTPException(503,'loyalty_posting_not_ready')
    try:
        ops.correct(store,settings.loyalty_shop_domain,entitlement_id,expected_revision,target_points,request_key,reason,reference,
                    lambda s,p:authorize(s,request,p), policy=policy_from_settings(settings))
    except Review:raise HTTPException(409,'loyalty_correction_conflict') from None
    except ValueError:raise HTTPException(400,'invalid_correction_request') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/resolve-review')
def resolve_order_review(request:Request,entitlement_id:int=Form(gt=0),expected_revision:int=Form(ge=0),
                         evidence_hash:str=Form(min_length=64,max_length=64),target_points:int=Form(ge=0),
                         request_key:str=Form(max_length=80),reference:str=Form(max_length=80),
                         confirmed:str=Form(default='',max_length=3)):
    auth(request,'admin.loyalty.correct')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    if confirmed!='yes':raise HTTPException(400,'resolution_confirmation_required')
    try:
        review.resolve_review(store,settings.loyalty_shop_domain,entitlement_id,expected_revision,evidence_hash,target_points,
            request_key,reference,lambda s,p:authorize(s,request,p),policy=policy_from_settings(settings),
            posting_allowed=not posting_gates(settings))
    except Review as exc:
        if str(exc)=='posting_paused':raise HTTPException(503,'loyalty_posting_not_ready') from None
        raise HTTPException(409,'loyalty_resolution_conflict') from None
    except ValueError:raise HTTPException(400,'invalid_resolution_request') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/release-identity-hold')
def release_identity_hold(request:Request,account_id:int=Form(gt=0),hold_hash:str=Form(min_length=64,max_length=64),
                          request_key:str=Form(max_length=80),reference:str=Form(max_length=80),
                          attested:str=Form(default='',max_length=3)):
    auth(request,'admin.loyalty.correct')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    if attested!='yes':raise HTTPException(400,'attestation_required')
    try:
        review.release_identity_hold(store,settings.loyalty_shop_domain,account_id,hold_hash,True,request_key,reference,
            lambda s,p:authorize(s,request,p))
    except Review:raise HTTPException(409,'loyalty_identity_hold_conflict') from None
    except ValueError:raise HTTPException(400,'invalid_release_request') from None
    return RedirectResponse('/loyalty',status_code=303)


@router.post('/loyalty/rebuild-check')
def rebuild_check(request:Request):
    user=auth(request,'admin.loyalty.reconcile')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    differences=store.rebuild_check(settings.loyalty_shop_domain)
    from ..models import AuditLog
    def record(s):
        authorize(s,request,'admin.loyalty.reconcile')
        s.add(AuditLog(actor_user_id=user.id,action='loyalty.rebuild_check',resource_key='admin.loyalty.reconcile',details_json=json.dumps({'mismatch_count':len(differences)})))
    store.transaction(record)
    return {'matches':not differences,'differences':differences}


@router.post('/loyalty/verify-attachment')
def verify_order_attachment(request:Request,entitlement_id:int=Form(gt=0),expected_revision:int=Form(ge=0),
                            evidence_hash:str=Form(min_length=64,max_length=64),attached_at:str=Form(max_length=40),
                            request_key:str=Form(max_length=80),reference:str=Form(max_length=80)):
    auth(request,'admin.loyalty.correct')
    if not schema_ready(store.engine):raise HTTPException(503,'loyalty_schema_not_ready')
    try:
        policy=policy_from_settings(settings)
        ops.verify_attachment(store,policy,entitlement_id,expected_revision,evidence_hash,attached_at,request_key,reference,
                              lambda s,p:authorize(s,request,p))
    except Review:raise HTTPException(409,'loyalty_attachment_conflict') from None
    except ValueError:raise HTTPException(400,'invalid_attachment_request') from None
    return RedirectResponse('/loyalty',status_code=303)
