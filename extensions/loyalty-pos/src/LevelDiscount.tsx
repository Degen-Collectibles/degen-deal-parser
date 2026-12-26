import {useEffect, useRef, useState} from 'preact/hooks';
import {acquireCartDiscountLock, cartLockKey, releaseCartDiscountLock} from './discountLock';
import type {ContextApi} from './LoyaltyView';

type Level = {name:string; percent:number};
const MAX_LINES = 100;

function sessionKey(api:ContextApi) {
  const s=api.session.currentSession;
  return JSON.stringify([api.customer.id,s?.shopId,s?.shopDomain,s?.userId,s?.locationId,api.session.staffMember?.value?.id]);
}

function eligibleCart(api:ContextApi) {
  const cart=api.cart?.current.value;
  if (api.connectivity.current.value.internetConnected!=='Connected' ||
      !cart || cart.editable===false || cart.customer?.id!==api.customer.id ||
      cart.cartDiscount || cart.cartDiscounts.length ||
      cart.lineItems.some(line=>line.discounts.length || line.discountAllocations?.length)) return undefined;
  return cart;
}

function basis(api:ContextApi) {
  const cart=api.cart?.current.value;
  return JSON.stringify([cart?.customer,cart?.lineItems.map(({discounts,discountAllocations,taxLines,...line})=>line)]);
}

function discountsApplied(api:ContextApi, selected:string[], title:string, percent:number) {
  const cart=api.cart?.current.value;
  if (!cart || cart.customer?.id!==api.customer.id || cart.cartDiscount || cart.cartDiscounts.length ||
      api.connectivity.current.value.internetConnected!=='Connected')return false;
  const remaining=new Set(selected);
  if (!remaining.size || remaining.size!==selected.length)return false;
  for (const line of cart.lineItems) {
    if (!remaining.delete(line.uuid)) {
      if(line.discounts.length || line.discountAllocations?.length)return false;
      continue;
    }
    // Shopify accepts a title on write. The cart returns a numeric amount and
    // discountDescription. An allocation alone cannot prove the audited rate.
    const [discount]=line.discounts;
    if (line.isGiftCard || line.discounts.length!==1 || discount.discountDescription!==title ||
        discount.type!=='Percentage' || discount.amount!==percent)return false;
  }
  return remaining.size===0;
}

export function LevelDiscount({api,level}:{api:ContextApi;level:Level}) {
  const [,setCartVersion]=useState(0);
  const [selected,setSelected]=useState<string[]>([]);
  const [message,setMessage]=useState('');
  const mounted=useRef(true);
  const pending=useRef<AbortController>();
  const busy=useRef(false);
  const generation=useRef(0);
  const [working,setWorking]=useState(false);
  useEffect(()=>{
    mounted.current=true;
    let lastBasis=basis(api);
    const unsubCart=api.cart?.current.subscribe(()=>{
      const next=basis(api);
      if(pending.current || lastBasis!==next)generation.current++;
      lastBasis=next;
      pending.current?.abort();
      if(mounted.current){setCartVersion(n=>n+1);setSelected([]);}
    });
    const unsubStaff=api.session.staffMember?.subscribe?.(()=>{
      generation.current++;
      pending.current?.abort();
      if(mounted.current){setSelected([]);setMessage('');}
    });
    const unsubNetwork=api.connectivity.current.subscribe(state=>{
      if(state.internetConnected!=='Connected'){generation.current++;pending.current?.abort();}
      if(mounted.current)setCartVersion(n=>n+1);
    });
    return ()=>{mounted.current=false;generation.current++;pending.current?.abort();unsubCart?.();unsubStaff?.();unsubNetwork();};
  },[api]);
  const cart=eligibleCart(api);
  const lines=cart?.lineItems.filter(line=>!line.isGiftCard && line.title) || [];
  const label='Degen '+level.name;
  const discountBps=Math.round(level.percent*100);
  function toggle(uuid:string) {
    setSelected(ids=>{
      if(ids.includes(uuid))return ids.filter(id=>id!==uuid);
      if(ids.length>=MAX_LINES){setMessage(`Select at most ${MAX_LINES} lines at once.`);return ids;}
      return [...ids,uuid];
    });
  }
  async function apply() {
    if(busy.current || !selected.length || selected.length>MAX_LINES || !api.cart || !eligibleCart(api))return;
    const lockKey=cartLockKey(api);
    if(!acquireCartDiscountLock(lockKey)){
      setMessage('Another discount is already being applied. Wait for it to finish.');
      return;
    }
    const operation=++generation.current;
    const initialCart=JSON.stringify(cart);
    const originalBasis=basis(api);
    const initialContext=sessionKey(api);
    const customer=api.customer.id;
    const chosen=[...selected];
    busy.current=true;setWorking(true);setMessage('');
    // Only bound the read/authorization phase. A native cart write might
    // still succeed after a timeout, so never release its lock early.
    const controller=new AbortController();
    pending.current=controller;
    const timer=setTimeout(()=>controller.abort(),10000);
    const cancelled=new Promise<never>((_,reject)=>{
      controller.signal.addEventListener('abort',()=>reject(Error('expired')),{once:true});
    });
    try {
      const token=await Promise.race([cancelled,api.session.getSessionToken()]);
      if(!token || !mounted.current || controller.signal.aborted || sessionKey(api)!==initialContext ||
         initialCart!==JSON.stringify(eligibleCart(api)))throw Error('changed');
      const response=await Promise.race([cancelled,fetch('/api/loyalty/pos/customers/'+customer+'/level-discount',{
        method:'POST',
        headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
        body:JSON.stringify({line_count:chosen.length,level_name:level.name,discount_bps:discountBps}),
        credentials:'omit',
        cache:'no-store',
        signal:controller.signal,
      })]);
      if(!response.ok)throw Error(response.status===409?'changed':'failed');
      const fresh=await Promise.race([cancelled,response.json()]) as {customer_id?:unknown;level_discount_available?:unknown;audit_id?:unknown;level?:{name?:unknown;percent?:unknown}};
      const current=eligibleCart(api);
      if(!mounted.current || controller.signal.aborted || sessionKey(api)!==initialContext || !current || customer!==api.customer.id ||
        fresh.customer_id!==String(customer) || fresh.level_discount_available!==true ||
        !Number.isSafeInteger(fresh.audit_id) || (fresh.audit_id as number)<=0 ||
        fresh.level?.name!==level.name || fresh.level?.percent!==level.percent ||
        initialCart!==JSON.stringify(current) ||
        !chosen.every(id=>current.lineItems.some(line=>line.uuid===id && !line.isGiftCard && line.title))) {
        if(mounted.current)setMessage('The customer, level, or cart changed. Refresh before applying a discount.');
        return;
      }
      // An audit row records a decision in the past. Read the current benefit
      // using a fresh POS token without creating another authorization.
      const lastToken=await Promise.race([cancelled,api.session.getSessionToken()]);
      const unchanged=()=>mounted.current && !controller.signal.aborted && generation.current===operation &&
        sessionKey(api)===initialContext && initialCart===JSON.stringify(eligibleCart(api));
      if(!lastToken || !unchanged())throw Error('changed');
      const snapshot=await Promise.race([cancelled,fetch('/api/loyalty/pos/customers/'+customer+'?limit=10',{
        headers:{Authorization:'Bearer '+lastToken},credentials:'omit',cache:'no-store',signal:controller.signal,
      })]);
      if(!snapshot.ok)throw Error('changed');
      const live=await Promise.race([cancelled,snapshot.json()]);
      if(!unchanged() || live.customer_id!==String(customer) || live.level_discount_available!==true ||
         live.needs_review!==false || live.updates_pending!==false ||
         live.level?.name!==level.name || live.level?.percent!==level.percent)throw Error('changed');
      const title=`${label} #${fresh.audit_id}`;
      clearTimeout(timer);
      pending.current=undefined;
      await api.cart.bulkSetLineItemDiscounts(chosen.map(lineItemUuid=>({lineItemUuid,
        lineItemDiscount:{title,type:'Percentage',amount:String(level.percent)}})));
      if(!mounted.current || sessionKey(api)!==initialContext)return;
      setSelected([]);
      if(generation.current===operation && basis(api)===originalBasis && discountsApplied(api,chosen,title,level.percent)) {
        setMessage('Discount applied. Check the discounted lines and total in the cart before taking payment.');
      } else {
        setMessage('Discount could not be confirmed on every selected line. Check the cart before taking payment.');
      }
    } catch (err) {
      if(mounted.current) {
        setMessage(err instanceof Error && err.message==='changed'
          ?'The customer, level, or cart changed. Refresh before applying a discount.'
          :'Check the cart for applied discounts before trying again.');
      }
    } finally {
      clearTimeout(timer);
      pending.current=undefined;
      releaseCartDiscountLock(lockKey);
      busy.current=false;
      if(mounted.current)setWorking(false);
    }
  }
  return <s-stack direction="block" gap="base">
    <s-text type="strong">{label} · {level.percent}% off</s-text>
    <s-text>Cashier discretion: select market-price merchandise only. Leave MSRP items unselected. Cannot combine with point rewards.</s-text>
    {lines.map(line=><s-button key={line.uuid} variant="secondary" disabled={working}
      onClick={()=>toggle(line.uuid)}>
      {selected.includes(line.uuid)?'Selected: ':'Select: '}{line.title} × {line.quantity}
    </s-button>)}
    {lines.length>0?<s-button disabled={!selected.length || working} onClick={apply}>Apply {level.percent}% to {selected.length} selected</s-button>:
      <s-text>Attach this customer to a cart with eligible items and no other discounts.</s-text>}
    {message && <s-text>{message}</s-text>}
  </s-stack>;
}
