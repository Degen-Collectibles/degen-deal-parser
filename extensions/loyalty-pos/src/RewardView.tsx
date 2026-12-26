import {useEffect, useRef, useState} from 'preact/hooks';
import {acquireCartDiscountLock, cartLockKey, releaseCartDiscountLock} from './discountLock';
import type {ContextApi} from './LoyaltyView';

type Terms = {points:number;discount_cents:number;minimum_cents:number};
type Status = {available_points:number;reserved_points:number;needs_review:boolean;issuance_enabled?:boolean;rewards:Terms[]};
type Reservation = {redemption_id:number;state:string;code:string|null;can_cancel?:boolean;eligible_variant_ids:string[];custom_sales?:boolean}&Partial<Terms>;
// A discount is never more than 20% of the merchandise minimum.
const validTerms=(t:Partial<Terms>|undefined):t is Terms=>!!t && [t.points,t.discount_cents,t.minimum_cents].every(Number.isSafeInteger) &&
  t.points!>0 && t.discount_cents!>0 && t.minimum_cents!>=t.discount_cents!*5;
// Survives modal remounts while a native mutation is still unresolved.
const pendingApplications=new Set<string>();
const dollars=(cents:number)=>`$${(cents/100).toFixed(2)}`;
// Some register runtimes (Android) do not provide crypto.randomUUID.
export function newRequestKey() {
  const c=(globalThis as {crypto?:Crypto}).crypto;
  if(typeof c?.randomUUID==='function')return c.randomUUID();
  const bytes=new Uint8Array(16);
  if(typeof c?.getRandomValues==='function')c.getRandomValues(bytes);
  else for(let i=0;i<16;i++)bytes[i]=Math.floor(Math.random()*256);
  return Array.from(bytes,b=>b.toString(16).padStart(2,'0')).join('');
}
export function cartVariantIds(api:ContextApi) {
  const lines=api.cart?.current.value.lineItems??[];
  return [...new Set(lines.filter(l=>Number.isSafeInteger(l.variantId) && l.variantId!>0)
    .map(l=>`gid://shopify/ProductVariant/${l.variantId}`))].sort();
}
export function hasCustomSales(api:ContextApi) {
  return !!api.cart?.current.value.lineItems.some(l=>l.variantId==null && !l.isGiftCard);
}
// Parse the register's decimal representation. Rounding a fraction of a
// cent can make a short basket eligible or confirm the wrong discount.
function exactCents(value:unknown) {
  if(typeof value!=='string' && typeof value!=='number')return;
  const match=/^(\d+)(?:\.(\d{1,2}))?$/.exec(String(value));
  if(!match)return;
  const cents=Number(match[1]+(match[2]??'').padEnd(2,'0'));
  if(Number.isSafeInteger(cents))return cents;
}
export function canRedeem(api:ContextApi, minimum:number, eligible?:string[]) {
  const cart=api.cart?.current.value;
  if(!cart || cart.editable===false || cart.customer?.id!==api.customer.id ||
    cart.cartDiscount || cart.cartDiscounts.length ||
    !cart.lineItems.length || !cart.lineItems.every(l=>!l.discounts.length && !l.discountAllocations?.length))return false;
  const ids=cartVariantIds(api);
  const custom=hasCustomSales(api);
  if((!ids.length && !custom) || ids.length>100)return false;
  if(cart.lineItems.some(l=>l.variantId!=null && (!Number.isSafeInteger(l.variantId) || l.variantId<=0)))return false;
  // Custom-sale codes cover the order. Keep excluded catalog items out of that
  // flow; receipt verification remains authoritative after checkout.
  const excluded=cart.lineItems.filter(l=>l.isGiftCard ||
    (l.variantId!=null && eligible && !eligible.includes(`gid://shopify/ProductVariant/${l.variantId}`)));
  if(custom && excluded.length)return false;
  let subtotal=exactCents(cart.subtotal);
  if(subtotal===undefined || !Number.isSafeInteger(minimum) || minimum<=0)return false;
  for(const line of excluded) {
    const price=exactCents(line.price);
    if(typeof line.price!=='number' || price===undefined || !Number.isSafeInteger(line.quantity) || line.quantity<=0)return false;
    const deduction=price*line.quantity;
    if(!Number.isSafeInteger(deduction) || deduction>subtotal)return false;
    subtotal-=deduction;
  }
  return subtotal>=minimum;
}
type Cart = NonNullable<ContextApi['cart']>['current']['value'];
const cartBasis=(cart:Cart)=>JSON.stringify({customer:cart.customer,
  lines:cart.lineItems.map(({discounts,discountAllocations,taxLines,...line})=>line)});
export function appliedReward(api:ContextApi, code:string, cents:number, basis:string, eligible?:string[], originalSubtotal?:string) {
  const cart=api.cart?.current.value;
  if(!cart || cart.editable===false || cart.customer?.id!==api.customer.id || cartBasis(cart)!==basis)return false;
  if(!Number.isSafeInteger(cents) || cents<=0)return false;
  if(originalSubtotal!==undefined) {
    const before=exactCents(originalSubtotal), after=exactCents(cart.subtotal);
    if(before===undefined || after===undefined || (after!==before && after!==before-cents))return false;
  }
  const discounts=cart.cartDiscounts.length?cart.cartDiscounts:(cart.cartDiscount?[cart.cartDiscount]:[]);
  const discountCents=(discount:typeof discounts[number])=>
    discount.discountDescription===code && discount.type!=='Percentage' &&
    typeof discount.amount==='number' && discount.amount>0 && (!discount.currency || discount.currency==='USD')
      ?exactCents(discount.amount):undefined;
  if(discounts.length>1 || discounts.some(d=>discountCents(d)!==cents) ||
     (cart.cartDiscount && discountCents(cart.cartDiscount)!==cents))return false;
  let lineDiscountCents=0, allocatedCents=0, hasAllocations=false;
  for(const line of cart.lineItems) {
    const allocations=line.discountAllocations??[];
    if(!line.discounts.length && !allocations.length)continue;
    if(line.isGiftCard || (line.variantId!=null && eligible && !eligible.includes(`gid://shopify/ProductVariant/${line.variantId}`)))return false;
    if(line.discounts.length>1)return false;
    for(const d of line.discounts) {
      const amount=discountCents(d);
      if(amount===undefined || amount>cents-lineDiscountCents)return false;
      lineDiscountCents+=amount;
    }
    for(const allocation of allocations) {
      const money=allocation.allocatedAmount;
      const amount=exactCents(money.amount);
      if(money.currencyCode!=='USD' || amount===undefined || amount>cents-allocatedCents)return false;
      allocatedCents+=amount;
      hasAllocations=true;
    }
  }
  if(hasAllocations && allocatedCents!==cents)return false;
  if(lineDiscountCents && lineDiscountCents!==cents)return false;
  if(!discounts.length && lineDiscountCents!==cents)return false;
  return true;
}

export function RewardView({api}:{api:ContextApi}) {
  const [status,setStatus]=useState<Status>();
  const [reservation,setReservation]=useState<Reservation>();
  // The reward this checkout is using, once a cashier has picked one.
  const [chosen,setChosen]=useState<Terms>();
  const [message,setMessage]=useState('Loading rewards…');
  const [busy,setBusy]=useState(false);
  const [countsKnown,setCountsKnown]=useState(false);
  const [reload,setReload]=useState(0);
  const [,redraw]=useState(0);
  const requestKey=useRef<string>();
  const revision=useRef(0);
  const generation=useRef(0);
  const writing=useRef(false);
  const transport=useRef<AbortController>();
  // A native discount changes totals and allocations, but never the cashier or merchandise.
  const basisRevision=useRef(0);
  const applicationAttempted=useRef(false);
  const mounted=useRef(true);
  const customer=api.customer.id;
  const identity=()=>JSON.stringify([api.customer.id,api.session.currentSession,
    api.session.staffMember.value?.id,api.connectivity.current.value.internetConnected]);
  const initial=useRef(identity());
  const current=()=>mounted.current && initial.current===identity();
  function operation() {
    const id=++generation.current;
    const start=revision.current;
    const basisStart=basisRevision.current;
    const cart=JSON.stringify(api.cart?.current.value);
    const own=()=>mounted.current && generation.current===id;
    const basis=api.cart && cartBasis(api.cart.current.value);
    const valid=()=>own() && current() && basisRevision.current===basisStart &&
      basis===(api.cart && cartBasis(api.cart.current.value));
    const unchanged=()=>valid() && revision.current===start && cart===JSON.stringify(api.cart?.current.value);
    return {own,valid,unchanged};
  }
  function finish(op:ReturnType<typeof operation>) {
    if(op.own()){writing.current=false;setBusy(false);}
  }
  async function request(body?:object,stillValid?:()=>boolean) {
    const controller=new AbortController();
    transport.current=controller;
    let timer:ReturnType<typeof setTimeout>;
    const timeout=new Promise<never>((_,reject)=>{timer=setTimeout(()=>{
      controller.abort();reject(Error('Reward request timed out. Check the reward before trying again.'));
    },45000);});
    try {
      return await Promise.race([timeout,(async()=>{
      const token=await api.session.getSessionToken();
      if(controller.signal.aborted)throw Error('Reward request timed out.');
      if(!token || !current() || api.connectivity.current.value.internetConnected!=='Connected')throw Error('Customer or staff changed. Reopen rewards.');
      if(stillValid && !stillValid())throw Error('Cart changed. Check the cart and try again.');
      const result=await fetch(`/api/loyalty/pos/customers/${customer}/rewards`,{
        method:body?'POST':'GET',headers:{Authorization:`Bearer ${token}`,...(body?{'Content-Type':'application/json'}:{})},
        body:body?JSON.stringify(body):undefined,credentials:'omit',cache:'no-store',signal:controller.signal});
      if(!result.ok) {
        const error=await result.json().catch(()=>({}));
        const messages:Record<string,string>={
          no_eligible_merchandise:'This cart has no eligible physical merchandise.',
          custom_sale_excluded_items:'Please sell gift cards or services separately when using a reward with custom sales.',
          reward_pricing_unsupported:'Rewards currently require USD prices with tax added at checkout.',
          catalog_incomplete:'Product eligibility could not be verified. Refresh the cart and try again.',
          request_key_conflict:'This pending reward belongs to an earlier cart. Ask an administrator to review it.',
        };
        throw Error(messages[error.error] ?? (result.status===503||result.status===404?'Redemption is not available yet.':
          'Reward could not be confirmed. Retry here or ask an administrator to review pending points.'));
      }
      return await result.json();
      })()]);
    } finally {
      clearTimeout(timer!);
      if(transport.current===controller)transport.current=undefined;
    }
  }
  useEffect(()=>{
    mounted.current=true;
    const refresh=()=>redraw(n=>n+1);
    // Remember transitions that a simple comparison after await would miss.
    let lastCart=JSON.stringify(api.cart?.current.value);
    let lastIdentity=identity();
    let lastBasis=api.cart && cartBasis(api.cart.current.value);
    const unsubscribe=api.cart?.current.subscribe(cart=>{
      const basis=cartBasis(cart);
      if(lastBasis!==basis)basisRevision.current++;
      lastBasis=basis;
      const next=JSON.stringify(cart);
      if(lastCart!==next)revision.current++;
      lastCart=next;
      refresh();
    });
    const sessionChanged=()=>{
      const next=identity();
      if(lastIdentity!==next){revision.current++;basisRevision.current++;}
      lastIdentity=next;
      refresh();
    };
    const staff=api.session.staffMember.subscribe(sessionChanged);
    const network=api.connectivity.current.subscribe(sessionChanged);
    const timer=setInterval(sessionChanged,250);
    const op=operation();
    // Never render a completed GET from a previous visit to this cart.
    function stale() {
      if(op.unchanged())return false;
      if(op.own() && current())setReload(n=>n+1);
      return true;
    }
    void request(undefined,op.unchanged).then(data=>{
      if(stale())return;
      if(data.customer_id!==String(customer) || typeof data.needs_review!=='boolean' ||
        ![data.available_points,data.reserved_points].every(Number.isSafeInteger) ||
        !Array.isArray(data.rewards) || !data.rewards.length || data.rewards.length>10 || !data.rewards.every(validTerms) ||
        new Set(data.rewards.map((r:Terms)=>r.points)).size!==data.rewards.length)throw Error('Invalid reward terms.');
      data.rewards=[...data.rewards].sort((a:Terms,b:Terms)=>a.points-b.points);
      setCountsKnown(true);setStatus(data);setMessage('Custom sales count as merchandise. Ask the customer before applying a reward. Gift cards and services are excluded; sell them separately when using custom sales. One reward per sale; no other discounts.');
      if(data.issuance_enabled!==true)setMessage('New rewards are paused. Existing rewards can still be checked or cancelled.');
      if(data.reserved_points>0 && !data.pending)setMessage('Points are reserved on another register. Use the original register or ask an administrator to review the reward.');
      if(data.pending && Number.isSafeInteger(data.pending.redemption_id) && typeof data.pending.request_key==='string') {
        setReservation(data.pending);requestKey.current=data.pending.request_key;
        if(validTerms(data.pending))setChosen({points:data.pending.points,discount_cents:data.pending.discount_cents,minimum_cents:data.pending.minimum_cents});
        setMessage(reload?'Cart changed. Check the reserved reward before continuing.':
          'A reward is already reserved for this checkout. Check its status before continuing.');
      }
    }).catch(error=>{if(!stale())setMessage(error.message);});
    return ()=>{
      mounted.current=false;generation.current++;revision.current++;transport.current?.abort();
      unsubscribe?.();staff();network();clearInterval(timer);
    };
  },[api,reload]);
  // A cancellation can coincide with a refund or another hold. Never infer
  // available points by adding the old reward to a stale displayed balance.
  async function readTotals(op:ReturnType<typeof operation>) {
    const revisionAtRead=revision.current;
    const valid=()=>op.valid() && revisionAtRead===revision.current;
    const data=await request(undefined,valid);
    if(!valid() || data.customer_id!==String(customer) || typeof data.needs_review!=='boolean' ||
       ![data.available_points,data.reserved_points].every(n=>Number.isSafeInteger(n) && n>=0))
      throw Error('Cannot confirm the balance. Reopen rewards and check the redemption.');
    setStatus(s=>s && {...s,available_points:data.available_points,reserved_points:data.reserved_points,
      issuance_enabled:data.issuance_enabled===true,needs_review:data.needs_review});
    setCountsKnown(true);
    return data;
  }
  async function redeem(reward:Terms) {
    if(writing.current || busy || applicationAttempted.current || !current() || !usable(reward))return;
    // A checkout that already holds a reward can only continue with that same reward.
    if(reservation && (!chosen || chosen.points!==reward.points))return;
    const lockKey=cartLockKey(api);
    if(!acquireCartDiscountLock(lockKey)){
      setMessage('Another discount is already being applied. Wait for it to finish.');
      return;
    }
    let lockHandedOff=false;
    writing.current=true;setBusy(true);
    const op=operation();
    const sameCheckout=op.unchanged;
    let reserved=false;
    try {
      // Everything that can throw stays inside try so the button never sticks disabled.
      const originalSubtotal=api.cart!.current.value.subtotal;
      const basis=cartBasis(api.cart!.current.value);
      requestKey.current??=newRequestKey();
      const variantIds=cartVariantIds(api);
      const custom=hasCustomSales(api);
      const scope={variant_ids:variantIds,...(custom?{custom_sales:true}:{})};
      const check=await request({action:'eligibility',...scope},sameCheckout);
      if(!sameCheckout())
        throw Error('Cart changed. Check the cart and try again.');
      if(check.taxes_included!==false || !Array.isArray(check.eligible_variant_ids) ||
        (!check.eligible_variant_ids.length && !custom) || (custom && check.custom_sales!==true) || !check.eligible_variant_ids.every((id:unknown)=>typeof id==='string' && variantIds.includes(id)) ||
        !canRedeem(api,reward.minimum_cents,check.eligible_variant_ids))
        throw Error(`At least ${dollars(reward.minimum_cents)} of eligible physical merchandise before tax is required. Custom sales count. Gift cards and services do not; sell them separately when using custom sales.`);
      // Only the point cost is sent; the server decides the discount and the minimum.
      setCountsKnown(false);
      const row:Reservation=await request({action:'reserve',request_key:requestKey.current,reward_points:reward.points,...scope},sameCheckout);
      if(!sameCheckout()) {
        // A hold may have been created. Recover it only from the current session's overview.
        if(op.own() && current()) {
          setStatus(undefined);setReservation(undefined);setChosen(undefined);
          setMessage('Cart changed. Checking for reserved points…');setReload(n=>n+1);
        }
        return;
      }
      if(!Number.isSafeInteger(row.redemption_id) || row.redemption_id<=0 ||
         (reservation && row.redemption_id!==reservation.redemption_id))
        throw Error('Reward response is unavailable. Check the redemption before retrying.');
      reserved=true;
      setReservation({...row,code:null});setChosen(reward);
      const sameTerms=(r:Reservation)=>r.points===reward.points && r.discount_cents===reward.discount_cents &&
        r.minimum_cents===reward.minimum_cents;
      const sameScope=(r:Reservation)=>(r.custom_sales??false)===custom && Array.isArray(r.eligible_variant_ids) &&
        JSON.stringify([...r.eligible_variant_ids].sort())===JSON.stringify([...check.eligible_variant_ids].sort());
      if(!sameTerms(row))
        throw Error('Reward terms changed. Do not complete checkout; cancel this reward and reopen rewards.');
      if(row.state!=='ready' || typeof row.code!=='string' || !/^DEGEN-[A-F0-9]{32}$/.test(row.code))
        throw Error('Reward is pending review. No new discount was applied.');
      if(!sameScope(row))
        throw Error('Eligibility changed. Do not complete checkout; ask an administrator to review the reward.');

      // Reserve may have completed before a refund or cancellation. Reconcile
      // first, then check the live owner and funding even if refresh was delayed.
      const live:Reservation=await request({action:'refresh',redemption_id:row.redemption_id},sameCheckout);
      if(!sameCheckout() || live.redemption_id!==row.redemption_id || live.state!=='ready' ||
         live.code!==row.code || !sameTerms(live) || !sameScope(live))
        throw Error('Reward changed. Do not complete checkout. Check the redemption before continuing.');
      const overview=await readTotals(op);
      const pending=overview.pending;
      if(!sameCheckout() || overview.customer_id!==String(customer) || overview.issuance_enabled!==true ||
         overview.needs_review!==false || !Number.isSafeInteger(overview.balance_points) ||
         overview.reserved_points!==reward.points || overview.balance_points<overview.reserved_points ||
         !Number.isSafeInteger(overview.available_points) || overview.available_points<0 ||
         pending?.redemption_id!==row.redemption_id || pending.request_key!==requestKey.current ||
         pending.state!=='ready' || !sameTerms(pending) || !canRedeem(api,reward.minimum_cents,row.eligible_variant_ids))
        throw Error('Reward could not be verified. Do not complete checkout. Check the redemption before continuing.');
      setReservation(row);
      if(pendingApplications.has(row.code))
        throw Error('Discount application is still pending. Check the cart and redemption before continuing.');
      applicationAttempted.current=true;
      pendingApplications.add(row.code);
      const deadline=Date.now()+3000;
      let nativeTimer:ReturnType<typeof setTimeout>;
      try {
        lockHandedOff=true;
        await Promise.race([Promise.resolve().then(()=>{
          if(!sameCheckout())throw Error('Cart changed. The points remain reserved. Reopen rewards.');
          return api.cart!.addCartCodeDiscount(row.code!);
        })
          .finally(()=>{pendingApplications.delete(row.code!);releaseCartDiscountLock(lockKey);}),new Promise<never>((_,reject)=>{
          nativeTimer=setTimeout(()=>reject(Error('Discount application timed out. Do not complete checkout. Check the cart and redemption; points remain reserved.')),3000);
        })]);
      } finally {clearTimeout(nativeTimer!);}
      while(op.valid() && !appliedReward(api,row.code,reward.discount_cents,basis,row.eligible_variant_ids,originalSubtotal) && Date.now()<deadline) {
        if(cartBasis(api.cart!.current.value)!==basis)break;
        await new Promise(resolve=>setTimeout(resolve,100));
      }
      if(!op.valid() || !appliedReward(api,row.code,reward.discount_cents,basis,row.eligible_variant_ids,originalSubtotal))
        throw Error('Discount could not be verified. Do not complete checkout. Check the customer, cart and discount; points remain reserved.');
      setMessage('Reward applied. Check the POS cart before payment. Points remain reserved until the completed order is verified.');
    } catch(error) {
      if(op.own() && current()) {
        if(reserved && !applicationAttempted.current)setStatus(s=>s && {...s,issuance_enabled:false});
        setMessage(error instanceof Error?error.message:'Reward could not be confirmed. Check the redemption.');
      }
    } finally {if(!lockHandedOff)releaseCartDiscountLock(lockKey);finish(op);}
  }
  async function check() {
    if(!reservation || writing.current || busy || !current())return;
    const op=operation();
    writing.current=true;setBusy(true);
    try {
      const row=await request({action:'refresh',redemption_id:reservation.redemption_id},op.unchanged);
      if(!op.unchanged() || row.redemption_id!==reservation.redemption_id)
        throw Error('Cart or reward changed. Reopen rewards to check the redemption.');
      setCountsKnown(false);
      await readTotals(op);
      if(!op.unchanged())return;
      setReservation(row);
      setMessage(row.state==='committed'?'Sale verified. Points redeemed.':
        row.state==='restored'?'Full refund verified. Reward points restored.':
        row.state==='cancelled'?'Reward cancelled. Check the cart and reopen rewards.':
        'Reward is still pending. Do not redeem again for this sale.');
    } catch(error) {if(op.own() && current())setMessage(error instanceof Error?error.message:'Unable to check reward.');}
    finally {finish(op);}
  }
  async function cancel() {
    if(!reservation || writing.current || busy || !current())return;
    const lockKey=cartLockKey(api);
    if(!acquireCartDiscountLock(lockKey)){
      setMessage('Discount application is still pending. Check the cart before cancelling.');return;
    }
    const op=operation();
    writing.current=true;setBusy(true);
    try {
      setCountsKnown(false);
      const row=await request({action:'cancel',redemption_id:reservation.redemption_id},op.unchanged);
      if(!op.unchanged() || row.redemption_id!==reservation.redemption_id)
        throw Error('Cart or reward changed. Check the original cart and redemption. Remove the reward discount only after confirming cancellation.');
      if(current() && row.state==='cancelled') {
        // The server confirmed the code is dead and unused, so the points are free again.
        // Take the dead discount off the cart when it is still the one we applied.
        const cart=api.cart?.current.value;
        const applied=cart?(cart.cartDiscounts.length?cart.cartDiscounts:(cart.cartDiscount?[cart.cartDiscount]:[])):[];
        const lineDiscounts=cart?.lineItems.flatMap(line=>line.discounts)??[];
        const hasLineAllocations=cart?.lineItems.some(line=>line.discountAllocations?.length);
        let cleared=!applied.length && !lineDiscounts.length && !hasLineAllocations;
        if(!cleared && reservation.code && (applied.length || lineDiscounts.length) &&
          [...applied,...lineDiscounts].every(d=>d.discountDescription===reservation.code) &&
          typeof api.cart?.removeCartDiscount==='function') {
          try {
            await api.cart.removeCartDiscount();
            const updated=api.cart.current.value;
            cleared=!updated.cartDiscount && !updated.cartDiscounts.length &&
              updated.lineItems.every(line=>!line.discounts.length && !line.discountAllocations?.length);
          } catch {cleared=false;}
        }
        if(!op.valid())throw Error('Cart changed. Verify cancellation on the original cart.');
        const totals=await readTotals(op);
        if(!op.valid())return;
        setReservation(undefined);setChosen(undefined);requestKey.current=undefined;applicationAttempted.current=false;
        setMessage(!cleared?'Reward cancelled. Remove the reward discount from the cart before continuing.':
          totals.available_points>=row.points?'Reward cancelled. The points are available again.':
          'Reward cancelled. Check the current points balance before continuing.');
        return;
      }
      await readTotals(op);
      if(op.unchanged()) {setReservation(row);setMessage(row.state==='committed' || row.state==='restored'?
        'This reward already belongs to a verified sale. Use the normal POS refund flow.':
        'Cancellation needs review. Check and remove the reward discount from the POS cart before continuing. Reserved points need administrator review before reuse.');}
    } catch(error) {if(op.own() && current())setMessage(error instanceof Error?error.message:'Cancellation could not be confirmed.');}
    finally {releaseCartDiscountLock(lockKey);finish(op);}
  }
  if(!current())return <s-text>Customer or staff changed. Reopen rewards.</s-text>;
  const holding=reservation?.state==='ready' || reservation?.state==='reserved';
  const open=!!status && status.issuance_enabled===true && !status.needs_review &&
    (holding || status.reserved_points===0);
  // A new reward needs enough available points; one already held only needs the cart to still qualify.
  const usable=(reward:Terms)=>open && (holding?chosen?.points===reward.points:status!.available_points>=reward.points) &&
    canRedeem(api,reward.minimum_cents);
  const offered=status?(reservation?(holding && chosen?[chosen]:[]):status.rewards):[];
  return <s-stack direction="block" gap="base" paddingBlock="base">
    <s-text type="strong">Redeem rewards</s-text>
    {status && <>
      {status.rewards.map(reward=><s-text key={reward.points}>{reward.points} points = {dollars(reward.discount_cents)} off {dollars(reward.minimum_cents)}+</s-text>)}
      <s-text>Minimums are merchandise before tax, including custom sales.</s-text>
      {countsKnown && <s-text>{status.available_points} available · {status.reserved_points} reserved</s-text>}
      {!reservation && !offered.some(usable) && <s-text>Add this customer to an eligible cart with no existing discounts and enough available points.</s-text>}
    </>}
    <s-text>{message}</s-text>
    {!status && <s-button disabled={busy} onClick={()=>setReload(n=>n+1)}>Refresh rewards</s-button>}
    {offered.map(reward=><s-button key={reward.points} disabled={!usable(reward) || busy || applicationAttempted.current} onClick={()=>redeem(reward)}>Use {reward.points} points for {dollars(reward.discount_cents)} off</s-button>)}
    {reservation && <s-button disabled={busy} onClick={check}>Check redemption</s-button>}
    {reservation && (['ready','reserved'].includes(reservation.state) || reservation.can_cancel===true) && <s-button disabled={busy} onClick={cancel}>Cancel this reward</s-button>}
  </s-stack>;
}
