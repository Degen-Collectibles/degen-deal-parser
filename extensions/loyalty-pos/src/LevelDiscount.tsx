import {useEffect, useRef, useState} from 'preact/hooks';
import type {ContextApi} from './LoyaltyView';

type Level = {name:string; percent:number};
function eligibleCart(api:ContextApi) {
  const cart=api.cart?.current.value;
  if (!cart || cart.editable===false || cart.customer?.id!==api.customer.id ||
      cart.cartDiscount || cart.cartDiscounts.length ||
      cart.lineItems.some(line=>line.discounts.length || line.discountAllocations?.length)) return undefined;
  return cart;
}

export function LevelDiscount({api,level}:{api:ContextApi;level:Level}) {
  const [,setCartVersion]=useState(0);
  const [selected,setSelected]=useState<string[]>([]);
  const [message,setMessage]=useState('');
  const busy=useRef(false);
  const [working,setWorking]=useState(false);
  useEffect(()=>api.cart?.current.subscribe(()=>{
    setCartVersion(n=>n+1);setSelected([]);
  }),[api]);
  const cart=eligibleCart(api);
  const lines=cart?.lineItems.filter(line=>!line.isGiftCard && line.title) || [];
  const title='Degen '+level.name;
  async function apply() {
    if(busy.current || !selected.length || !api.cart)return;
    const initial=JSON.stringify(cart);
    const customer=api.customer.id;
    busy.current=true;setWorking(true);setMessage('');
    try {
      const token=await api.session.getSessionToken();
      if(!token)throw Error();
      // Server re-verifies the customer's live level and logs a server-side
      // audit entry before the cashier applies line-item discounts to the cart.
      const response=await fetch('/api/loyalty/pos/customers/'+customer+'/level-discount',{
        method:'POST',
        headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
        body:JSON.stringify({line_count:selected.length}),
        credentials:'omit',
        cache:'no-store',
      });
      if(!response.ok)throw Error();
      const fresh=await response.json();
      const current=eligibleCart(api);
      if(!current || customer!==api.customer.id || fresh.customer_id!==String(customer) ||
        !fresh.level_discount_available || fresh.level?.name!==level.name ||
        fresh.level.percent!==level.percent || initial!==JSON.stringify(current) ||
        !selected.every(id=>current.lineItems.some(line=>line.uuid===id && !line.isGiftCard && line.title))) {
        setMessage('The customer, level, or cart changed. Refresh before applying a discount.');return;
      }
      await api.cart.bulkSetLineItemDiscounts(selected.map(lineItemUuid=>({lineItemUuid,
        lineItemDiscount:{title,type:'Percentage',amount:String(level.percent)}})));
      setSelected([]);setMessage('Check the discounted lines and total in the cart before taking payment.');
    } catch {setMessage('Check the cart for applied discounts before trying again.');}
    finally {busy.current=false;setWorking(false);}
  }
  return <s-stack direction="block" gap="base">
    <s-text type="strong">{title} · {level.percent}% off</s-text>
    <s-text>Cashier discretion: select market-price merchandise only. Leave MSRP items unselected. Cannot combine with point rewards.</s-text>
    {lines.map(line=><s-button key={line.uuid} variant="secondary" disabled={working}
      onClick={()=>setSelected(ids=>ids.includes(line.uuid)?ids.filter(id=>id!==line.uuid):[...ids,line.uuid])}>
      {selected.includes(line.uuid)?'Selected: ':'Select: '}{line.title} × {line.quantity}
    </s-button>)}
    {lines.length>0?<s-button disabled={!selected.length || working} onClick={apply}>Apply {level.percent}% to {selected.length} selected</s-button>:
      <s-text>Attach this customer to a cart with eligible items and no other discounts.</s-text>}
    {message && <s-text>{message}</s-text>}
  </s-stack>;
}
