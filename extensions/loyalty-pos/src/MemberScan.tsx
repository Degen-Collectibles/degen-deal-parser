import {useEffect, useRef, useState} from 'preact/hooks';
import type {Api} from '@shopify/ui-extensions/pos.home.modal.render';

export type ScanApi = Pick<Api, 'scanner' | 'session' | 'connectivity'> & {cart: Pick<Api['cart'], 'setCustomer' | 'current'>};
type State = {kind:'ready'} | {kind:'looking'} | {kind:'attached';already:boolean} |
  {kind:'confirm';choose:(replace:boolean)=>void} | {kind:'error';message:string};

// Must match the server's member code format. Anything else (a product
// barcode, a web link) is rejected here without a network request.
const CODE = /^DGR1[A-Z2-7]{26}$/;
const CUSTOMER = /^[1-9][0-9]{0,15}$/;
// POS can redeliver the previous scan when this screen opens. A scan that was
// already present, or that arrives this soon after opening, is not the
// cashier's: attaching it would credit the wrong customer.
export const REPLAY_MS = 400;
const unavailable = 'Rewards card scanning is unavailable. Reconnect and scan again, or look up the customer by name.';
const attachFailed = 'The register could not attach this customer. Check the cart before scanning again.';
const lockedCart = 'This cart cannot be edited. Return to an open cart and scan again.';
const discountedCart = 'Cannot switch customers on this discounted cart. Check the original customer and cancel any reserved reward before removing its discount.';
const messages:Record<number,string> = {
  404:'This card is not active. Look the customer up by name.',
  429:'Please wait a minute, then scan again.',
  401:'Loyalty access is unavailable.',
  403:'Loyalty access is unavailable.',
};
const known = [...Object.values(messages), attachFailed, lockedCart, discountedCart];

// A checkout can still carry a previous member's discount after a manual
// customer removal. A named store promotion on a guest cart is fine.
function protectsDiscount(cart:ScanApi['cart']['current']['value']) {
  const discounts=[cart.cartDiscount,...(cart.cartDiscounts??[]),
    ...cart.lineItems.flatMap(line=>line.discounts??[])].filter(d=>d!==undefined);
  const allocations=cart.lineItems.some(line=>line.discountAllocations?.length);
  if (cart.customer) return discounts.length>0 || allocations;
  return (allocations && !discounts.length) || discounts.some(discount=>{
    const name=discount.discountDescription?.trim();
    return !name || /^DEGEN[- ]/i.test(name);
  });
}

// A lookup belongs to the original cashier and basket, even for two anonymous carts.
function register(api:ScanApi) {
  const s=api.session.currentSession;
  return JSON.stringify([s.shopId,s.shopDomain,s.userId,s.locationId,api.session.staffMember.value?.id]);
}
function basket(api:ScanApi,cart=api.cart.current.value) {
  return JSON.stringify(cart);
}

export function MemberScan({api}:{api:ScanApi}) {
  const [state,setState]=useState<State>({kind:'ready'});
  const [sources,setSources]=useState(()=>api.scanner.sources.current.value ?? []);
  const retryCamera=useRef(false);
  const hasCamera=sources.includes('camera');
  const hasHardware=sources.includes('external') || sources.includes('embedded');

  useEffect(()=>api.scanner.sources.current.subscribe(value=>setSources(value ?? [])),[api]);
  useEffect(()=>{
    const opened=Date.now();
    const stale=api.scanner.scannerData.current.value;
    let active=true, busy=false, confirming=false;
    let attaching:number|undefined;
    let attachLines:string|undefined;
    let lastBasket=basket(api);
    let lookup:AbortController|undefined;
    let revision=0;
    const changed=()=>{revision++;lookup?.abort();};
    const unsubscribeStaff=api.session.staffMember.subscribe(changed);
    const unsubscribeConnection=api.connectivity.current.subscribe(changed);
    let attached:number|undefined;
    // A second hardware scan must never silently replace a confirmed customer.
    const unsubscribeCart=api.cart.current.subscribe(cart=>{
      const next=basket(api,cart);
      // A temporary switch invalidates a lookup even if the old cart comes back.
      // The expected native setCustomer event is already past the lookup.
      if (next!==lastBasket && (attaching===undefined || cart.customer?.id!==attaching ||
          JSON.stringify(cart.lineItems)!==attachLines)) changed();
      lastBasket=next;
      if (attached!==undefined && cart.customer?.id!==attached) {
        attached=undefined;
        setState({kind:'error',message:'The customer on the cart changed. Verify the customer and scan again.'});
      }
    });
    async function handle(code:string,confirmed?:{from:number;to:number;context:string}) {
      const originalCustomer=api.cart.current.value.customer?.id;
      if (!active || busy || confirming || attached!==undefined) return;
      const who=register(api);
      const context=()=>JSON.stringify([revision,register(api),basket(api)]);
      const original=context();
      if (confirmed && (originalCustomer!==confirmed.from || confirmed.context!==original)) {
        setState({kind:'error',message:attachFailed});return;
      }
      // The camera view covers this screen, so close it on every scan: the
      // cashier must see the result, including a rejected code.
      api.scanner.hideCameraScanner();
      if (!CODE.test(code)) {setState({kind:'error',message:'That is not a Degen Rewards card.'});return;}
      if (api.connectivity.current.value.internetConnected!=='Connected') {setState({kind:'error',message:unavailable});return;}
      busy=true;setState({kind:'looking'});
      const controller=new AbortController();
      lookup=controller;
      const timeout=setTimeout(()=>controller.abort(),10000);
      const cancelled=new Promise<never>((_,reject)=>{
        controller.signal.addEventListener('abort',()=>reject(Error(unavailable)),{once:true});
      });
      function checkContext() {
        if (!active || controller.signal.aborted || context()!==original) throw Error(attachFailed);
        if (api.connectivity.current.value.internetConnected!=='Connected') throw Error(unavailable);
      }
      async function resolveCard() {
        const token=await Promise.race([api.session.getSessionToken(),cancelled]);
        checkContext();
        if (!token) throw Error(messages[401]);
        const response=await Promise.race([cancelled,fetch('/api/loyalty/pos/member-codes/resolve',{method:'POST',
          headers:{Authorization:`Bearer ${token}`,'Content-Type':'application/json'},
          body:JSON.stringify({code}),credentials:'omit',cache:'no-store',signal:controller.signal})]);
        if (!response.ok) throw Error(messages[response.status] ?? unavailable);
        const id=(await Promise.race([response.json(),cancelled]) as {customer_id?:unknown}).customer_id;
        if (typeof id!=='string' || !CUSTOMER.test(id) || !Number.isSafeInteger(Number(id))) throw Error(unavailable);
        checkContext();
        return Number(id);
      }
      let next:State;
      try {
        const customer=await resolveCard();
        checkContext();
        if (confirmed && customer!==confirmed.to) throw Error(attachFailed);
        if (customer===originalCustomer) {
          attached=customer;
          setState({kind:'attached',already:true});
          return;
        }
        const cart=api.cart.current.value;
        if (cart.editable===false) throw Error(lockedCart);
        if (protectsDiscount(cart)) throw Error(discountedCart);
        if (originalCustomer!==undefined && !confirmed) {
          confirming=true;
          setState({kind:'confirm',choose:replace=>{
            if (!active || !confirming) return;
            confirming=false;
            // Recheck the card, connectivity and cart before switching.
            if (replace) void handle(code,{from:originalCustomer,to:customer,context:original});
            else setState({kind:'ready'});
          }});
          return;
        }
        // A delivered lookup may predate a revocation. A confirmed replacement
        // already did its second lookup on the cashier's explicit confirmation.
        if (!confirmed && await resolveCard()!==customer) throw Error(attachFailed);
        checkContext();
        attachLines=JSON.stringify(api.cart.current.value.lineItems);
        try {
          attaching=customer;
          await api.cart.setCustomer({id:customer});
          for (let attempt=0; active && api.cart.current.value.customer?.id!==customer && attempt<30; attempt++) {
            await new Promise(resolve=>setTimeout(resolve,100));
          }
          if (controller.signal.aborted || register(api)!==who || !active ||
              JSON.stringify(api.cart.current.value.lineItems)!==attachLines ||
              api.cart.current.value.customer?.id!==customer) throw Error(attachFailed);
        }
        catch {throw Error(attachFailed);}
        attached=customer;
        next={kind:'attached',already:false};
      } catch (error) {
        const message=error instanceof Error?error.message:'';
        next={kind:'error',message:known.includes(message)?message:unavailable};
      } finally {clearTimeout(timeout);lookup=undefined;busy=false;attaching=undefined;}
      if (active) setState(next);
    }
    const unsubscribe=api.scanner.scannerData.current.subscribe(result=>{
      if (result===stale || (!retryCamera.current && stale?.data && result?.data===stale.data) || Date.now()-opened<REPLAY_MS) return;
      const data=result?.data;
      if (typeof data==='string' && data.trim()) {retryCamera.current=false;void handle(data.trim());}
    });
    return ()=>{
      active=false;lookup?.abort();unsubscribe();unsubscribeCart();
      unsubscribeStaff();unsubscribeConnection();api.scanner.hideCameraScanner();
    };
  },[api]);
  // A register with no hardware scanner goes straight to the camera.
  useEffect(()=>{
    const available=api.scanner.sources.current.value ?? [];
    if (available.includes('camera') && !available.some(s=>s==='external' || s==='embedded')) api.scanner.showCameraScanner();
  },[api]);

  return <s-page heading="Scan rewards card">
    <s-scroll-box><s-box padding="base"><s-stack direction="block" gap="base">
      {state.kind==='attached'?<>
        <s-text type="strong">{state.already?'This customer is already on the cart.':'Customer added to the cart.'}</s-text>
        <s-text>This scan didn’t apply a reward. Ask which reward they want or if they’d like to save their points.</s-text>
        <s-text>To check a reward, close this screen, tap a cart item and choose Redeem rewards.</s-text>
        <s-text color="subdued">One points reward per sale. No other discounts.</s-text>
      </>:state.kind==='confirm'?<>
        <s-text tone="caution">A different customer is on this cart. Check the customer and any discounts before switching.</s-text>
        <s-button variant="secondary" onClick={()=>state.choose(false)}>Keep current customer</s-button>
        <s-button onClick={()=>state.choose(true)}>Switch to scanned customer</s-button>
      </>:state.kind==='looking'?<s-text>Looking up the card…</s-text>:<>
        {state.kind==='error' && <s-text tone="caution">{state.message}</s-text>}
        <s-text>{hasHardware?'Scan the code on the customer’s rewards card.':
          hasCamera?'Point the camera at the code on the customer’s rewards card.':
          'No scanner is available on this register. Look the customer up by name.'}</s-text>
        {hasCamera && <s-button variant="secondary" onClick={()=>{retryCamera.current=true;api.scanner.showCameraScanner();}}>Use camera</s-button>}
      </>}
    </s-stack></s-box></s-scroll-box>
  </s-page>;
}
