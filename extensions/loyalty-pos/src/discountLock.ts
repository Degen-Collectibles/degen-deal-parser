import type {ContextApi} from './LoyaltyView';

// Process-wide cart discount serialization shared between point-reward
// redemptions (RewardView) and spend-level discounts (LevelDiscount).
const activeLocks = new Set<string>();

export function cartLockKey(api: ContextApi): string {
  const s = api.session.currentSession;
  return `${s?.shopDomain ?? 'shop'}:${api.customer.id}`;
}

export function acquireCartDiscountLock(key: string): boolean {
  if (activeLocks.has(key)) return false;
  activeLocks.add(key);
  return true;
}

export function releaseCartDiscountLock(key: string): void {
  activeLocks.delete(key);
}
