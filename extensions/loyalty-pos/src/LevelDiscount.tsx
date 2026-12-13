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
  if (!cart || cart.editable===false || cart.customer?.id!==api.customer.id ||
      cart.cartDiscount || cart.cartDiscounts.length ||
      cart.lineItems.some(line=>line.discounts.length || line.discountAllocations?.length)) return undefined;
  return cart;
}

function discountsApplied(api:ContextApi, selected:string[], title:string) {
  const cart=api.cart?.current.value;
  if (!cart || cart.customer?.id!==api.customer.id) return false;
  return selected.every(uuid=>{
    const line=cart.lineItems.find(item=>item.uuid===uuid);
    if (!line) return false;
    return line.discounts.some(d=>(d as {title?:string}).title===title) ||
      Boolean(line.discountAllocations?.some(a=>(a as {title?:string}).title===title));
  });
}

export function LevelDiscount({api,level}:{api:ContextApi;level:Level}) {
  const [,setCartVersion]=useState(0);
  const [selected,setSelected]=useState<string[]>([]);
  const [message,setMessage]=useState('');
  const mounted=useRef(true);
  const busy=useRef(false);
  const [working,setWorking]=useState(false);
  useEffect(()=>{
    mounted.current=true;
    const unsubCart=api.cart?.current.subscribe(()=>{
      if(mounted.current){setCartVersion(n=>n+1);setSelected([]);}
    });
    const unsubStaff=api.session.staffMember?.subscribe?.(()=>{
      if(mounted.current){setSelected([]);setMessage('');}
    });
    return ()=>{mounted.current=false;unsubCart?.();unsubStaff?.();};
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
    if(busy.current || !selected.length || selected.length>MAX_LINES || !api.cart)return;
    const lockKey=cartLockKey(api);
    if(!acquireCartDiscountLock(lockKey)){
      setMessage('Another discount is already being applied. Wait for it to finish.');
      return;
    }
    const initialCart=JSON.stringify(cart);
    const initialContext=sessionKey(api);
    const customer=api.customer.id;
    const chosen=[...selected];
    busy.current=true;setWorking(true);setMessage('');
    try {
      const token=await api.session.getSessionToken();
      if(!token || !mounted.current || sessionKey(api)!==initialContext)throw Error('context');
      const response=await fetch('/api/loyalty/pos/customers/'+customer+'/level-discount',{
        method:'POST',
        headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
        body:JSON.stringify({line_count:chosen.length,level_name:level.name,discount_bps:discountBps}),
        credentials:'omit',
        cache:'no-store',
      });
      if(!response.ok)throw Error(response.status===409?'changed':'failed');
      const fresh=await response.json() as {customer_id?:unknown;level_discount_available?:unknown;audit_id?:unknown;level?:{name?:unknown;percent?:unknown}};
      const current=eligibleCart(api);
      if(!mounted.current || sessionKey(api)!==initialContext || !current || customer!==api.customer.id ||
        fresh.customer_id!==String(customer) || fresh.level_discount_available!==true ||
        !Number.isSafeInteger(fresh.audit_id) || (fresh.audit_id as number)<=0 ||
        fresh.level?.name!==level.name || fresh.level?.percent!==level.percent ||
        initialCart!==JSON.stringify(current) ||
        !chosen.every(id=>current.lineItems.some(line=>line.uuid===id && !line.isGiftCard && line.title))) {
        if(mounted.current)setMessage('The customer, level, or cart changed. Refresh before applying a discount.');
        return;
      }
      const title=`${label} #${fresh.audit_id}`;
      await api.cart.bulkSetLineItemDiscounts(chosen.map(lineItemUuid=>({lineItemUuid,
        lineItemDiscount:{title,type:'Percentage',amount:String(level.percent)}})));
      if(!mounted.current || sessionKey(api)!==initialContext)return;
      setSelected([]);
      if(discountsApplied(api,chosen,title)) {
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
