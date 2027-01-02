"""Overlapping updated-order windows and a bounded sweep of known entitlements."""
import json
from dataclasses import dataclass
from datetime import timedelta
from uuid import uuid4
from sqlalchemy import and_, or_, update
from sqlmodel import select
from .domain import Review, fingerprint, gid, timestamp
from .models import LoyaltyEntitlement, LoyaltyInbox, LoyaltyReconciliation
from .service import (LEASE_SECONDS, PILOT_EXCLUSION, LostLease, account_or_reward_exists,
                      dump, insert_missing, naive, pin_program)


# Shopify compares search bounds at sub-second precision, reports updatedAt in
# whole seconds, and treats the upper bound as inclusive.
BOUNDARY_SLACK = timedelta(seconds=2)
RESET_REASONS = ('reconciliation_page_inconsistent', 'reconciliation_cursor_invalid', 'reconciliation_page_too_large')
# A guest sale can only earn if a customer is attached within seven days.
GUEST_SWEEP = timedelta(days=8)
SETTLED_EXCLUSIONS = ('outside_customer_pilot', 'channel_excluded', 'prelaunch', 'test_order', 'location_excluded')


def whole_second(value):
    return value.replace(microsecond=0)


def sweep_interval(age):
    if age < timedelta(days=30): return timedelta(hours=6)
    if age < timedelta(days=120): return timedelta(days=1)
    return timedelta(days=7)


@dataclass(frozen=True)
class ScanLease:
    id: int
    token: str
    start: object
    end: object
    cursor: str | None


class Reconciler:
    def __init__(self,store,policy):
        self.store=store;self.policy=policy

    def claim(self,*,now=None):
        current=naive(now);launch=naive(self.policy.launch_at)
        def operation(s):
            insert_missing(s,LoyaltyReconciliation,dict(shop=self.policy.shop_domain,policy_hash=self.policy.digest()),['shop'])
            row=s.exec(select(LoyaltyReconciliation).where(LoyaltyReconciliation.shop==self.policy.shop_domain).with_for_update()).one()
            if not pin_program(row, self.policy):
                row.status='review';row.reason='program_policy_changed';s.add(row);return None
            if row.lease_until and row.lease_until>current: return None
            if not row.window_end:
                start=whole_second(max(launch,(row.completed_through-timedelta(minutes=10)) if row.completed_through else launch))
                # Exclude the most recent 30 seconds to reduce changing-page races.
                end=whole_second(min(current-timedelta(seconds=30),start+timedelta(days=1)))
                if end<=start:return None
                row.window_start=start;row.window_end=end;row.cursor=None;row.cursor_history_json='[]'
            row.lease_token=uuid4().hex;row.lease_until=current+timedelta(seconds=LEASE_SECONDS)
            row.status='scanning';row.reason='';row.checked_at=current;s.add(row);s.flush()
            return ScanLease(row.id,row.lease_token,row.window_start,row.window_end,row.cursor)
        return self.store.transaction(operation)

    def locked(self,s,lease,current):
        row=s.exec(select(LoyaltyReconciliation).where(LoyaltyReconciliation.id==lease.id).with_for_update()).one()
        if row.lease_token!=lease.token or not row.lease_until or row.lease_until<=current:
            raise LostLease('loyalty_scan_lease_lost')
        return row

    def page(self,lease,nodes,more,cursor,*,now=None):
        current=naive(now)
        def operation(s):
            row=self.locked(s,lease,current)
            history=json.loads(row.cursor_history_json)
            if more and (not nodes or not cursor or cursor in history or len(history)>=10000):
                raise Review('reconciliation_cursor_invalid')
            if len(nodes)>50:raise Review('reconciliation_page_too_large')
            seen=set()
            for node in nodes:
                oid=gid('Order',node['id']);updated=naive(node['updatedAt'])
                # Boundary and newer orders are safe to check: each job rereads
                # the canonical order. Only clearly older results imply a broken filter.
                if oid in seen or updated<whole_second(row.window_start)-BOUNDARY_SLACK:
                    raise Review('reconciliation_page_inconsistent')
                seen.add(oid)
                evidence={'order_id':oid,'updated_at':timestamp(node['updatedAt']).isoformat()}
                # Overlapping windows observe the same version; queue it once.
                key='scan:'+fingerprint(evidence)
                self.enqueue(s,oid,key,evidence,current)
            # Work and cursor commit in ONE transaction, never page acknowledgments
            # ahead of durable per-order jobs. Crashes replay the same business keys.
            row.cursor=cursor if more else None
            row.cursor_history_json=dump(history+[cursor]) if more else '[]'
            row.checked_at=current;row.lease_until=current+timedelta(seconds=LEASE_SECONDS)
            if not more:
                row.completed_through=row.window_end;row.window_start=None;row.window_end=None
                row.lease_token=None;row.lease_until=None;row.status='idle'
            s.add(row)
        self.store.transaction(operation)

    def enqueue(self,s,oid,key,evidence,current):
        insert_missing(s,LoyaltyEntitlement,dict(shop=self.policy.shop_domain,order_id=oid,next_check_at=current,created_at=current),['shop','order_id'])
        insert_missing(s,LoyaltyInbox,dict(shop=self.policy.shop_domain,delivery_id=key,topic='reconciliation',order_id=oid,
            payload_hash=fingerprint(evidence),evidence_json=dump(evidence),received_at=current,available_at=current),['shop','delivery_id'])

    def fail(self,lease,reason,*,now=None,checkpoint=False):
        current=naive(now)
        def operation(s):
            row=self.locked(s,lease,current)
            row.status='pending' if checkpoint else 'review';row.reason=reason;row.checked_at=current
            if not checkpoint and reason in RESET_REASONS:
                # Restart from completed_through so one bad page cannot pin the scan.
                row.window_start=None;row.window_end=None;row.cursor=None;row.cursor_history_json='[]'
            row.lease_token=None;row.lease_until=None;s.add(row)
        self.store.transaction(operation)

    def recover_known(self,*,now=None,limit=25):
        current=naive(now)
        if not 1<=limit<=100:raise ValueError('invalid_recovery_limit')
        def operation(s):
            # Only skip the periodic sweep. New webhooks and overlapping
            # updated-order scans always recheck identity and evidence.
            order = LoyaltyEntitlement
            compact = and_(order.status == 'excluded', order.reason == 'outside_customer_pilot',
                order.observed_evidence_json == PILOT_EXCLUSION, order.customer_id.is_not(None),
                order.account_id.is_(None), order.revision == 0, order.posted_points == 0,
                order.identity_hold.is_(False), order.manual_hold.is_(False),
                ~account_or_reward_exists(order.shop, order.customer_id, order.order_id))
            # Settled orders that hold no points stay covered by webhooks and
            # the updated-order scan without a permanent periodic sweep.
            settled = and_(order.account_id.is_(None), order.revision == 0, order.posted_points == 0,
                order.identity_hold.is_(False), order.manual_hold.is_(False),
                order.created_at < current - GUEST_SWEEP,
                or_(and_(order.status == 'excluded', order.reason.in_(SETTLED_EXCLUSIONS)),
                    and_(order.status == 'pending', order.reason == 'customer_unattached')))
            rows=s.exec(select(LoyaltyEntitlement).where(LoyaltyEntitlement.shop==self.policy.shop_domain,
                ~compact, ~settled,
                LoyaltyEntitlement.next_check_at<=current,
                or_(LoyaltyEntitlement.lease_until.is_(None),LoyaltyEntitlement.lease_until<=current))
                .order_by(LoyaltyEntitlement.next_check_at,LoyaltyEntitlement.id).limit(limit).with_for_update()).all()
            count=0
            for row in rows:
                # Coalesce an outstanding job instead of multiplying a backlog.
                pending=s.exec(select(LoyaltyInbox.id).where(LoyaltyInbox.shop==row.shop,LoyaltyInbox.order_id==row.order_id,
                    LoyaltyInbox.status.in_(['queued','processing']))).first()
                if pending is None:
                    evidence={'order_id':row.order_id}
                    self.enqueue(s,row.order_id,'recovery:'+fingerprint([row.id,row.next_check_at.isoformat()]),evidence,current)
                    count+=1
                row.next_check_at=current+sweep_interval(current-row.created_at);s.add(row)
            return count
        return self.store.transaction(operation)
