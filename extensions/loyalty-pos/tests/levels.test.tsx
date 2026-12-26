import {afterEach,expect,test,vi} from 'vitest';
import {cleanup,fireEvent,render,screen,waitFor} from '@testing-library/preact';
import {acquireCartDiscountLock,cartLockKey,releaseCartDiscountLock} from '../src/discountLock';
import {LevelDiscount} from '../src/LevelDiscount';
import type {ContextApi} from '../src/LoyaltyView';

afterEach(()=>{cleanup();vi.unstubAllGlobals();});
const level={name:'Gold',percent:5};
type Discounts=NonNullable<ContextApi['cart']>['current']['value']['lineItems'][number]['discounts'];
type Readback='rate'|'type'|'input only'|'extra line'|'duplicate'|'stacked';
function register(opts?:{applyMutatesCart?:boolean;appliedTitle?:string;rejectApply?:boolean;existingDiscount?:boolean;readback?:Readback}){
  const lines=['Market Box','MSRP Pack','Gift Card'].map((title,i)=>({
    uuid:String(i),title,quantity:1,isGiftCard:i===2,
    discounts:(opts?.existingDiscount && i===0?[{discountDescription:'Existing',amount:1}]:[]) as Discounts,
    discountAllocations:[],
  }));
  const value={customer:{id:101},cartDiscounts:[] as Discounts,lineItems:lines};
  const apply=vi.fn(async(items:Parameters<NonNullable<ContextApi['cart']>['bulkSetLineItemDiscounts']>[0])=>{
    if(opts?.rejectApply)throw Error('native_failed');
    if(opts?.applyMutatesCart!==false){
      for(const item of items){
        const found=value.lineItems.find(l=>l.uuid===item.lineItemUuid);
        if(!found)continue;
        const input=item.lineItemDiscount;
        const readback:Discounts[number]={
          discountDescription:opts?.appliedTitle ?? input.title,
          type:opts?.readback==='type'?'FixedAmount':input.type,
          amount:opts?.readback==='rate'?50:Number(input.amount),
        };
        // An echoed write object is not a native cart discount.
        if(opts?.readback==='input only') {
          Object.assign(readback,{title:input.title,discountDescription:undefined});
        }
        found.discounts.push(readback);
        if(opts?.readback==='duplicate')found.discounts.push(readback);
        if(opts?.readback==='extra line')value.lineItems[1].discounts.push(readback);
        if(opts?.readback==='stacked')value.cartDiscounts.push(readback);
      }
    }
  });
  const staffCallbacks=new Set<()=>void>();
  const staffSub={value:{id:1},subscribe:(fn:()=>void)=>{staffCallbacks.add(fn);return ()=>staffCallbacks.delete(fn);}};
  const connectivity={current:{value:{internetConnected:'Connected'},subscribe:()=>()=>{}}};
  const api={customer:{id:101},connectivity,cart:{current:{value,subscribe:()=>()=>{}},bulkSetLineItemDiscounts:apply},
    session:{currentSession:{shopId:1,shopDomain:'test.myshopify.com',userId:1,locationId:1},staffMember:staffSub,getSessionToken:async()=>'test'}} as unknown as ContextApi;
  return {api,value,apply,staffSub,connectivity,staffCallbacks};
}

test.each(['rate','type','input only','extra line','duplicate','stacked'] as const)('blocks a false tier success for %s',async readback=>{
  const {api,apply}=register({readback});
  vi.stubGlobal('fetch',vi.fn(async()=>new Response(JSON.stringify({customer_id:'101',level,needs_review:false,updates_pending:false,level_discount_available:true,audit_id:7}))));
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/could not be confirmed|Discount applied/);
  expect(apply).toHaveBeenCalledOnce();
  expect(screen.queryByText(/Discount applied/)).toBeNull();
});

test('a cashier changing away and back invalidates the previous tier authorization',async()=>{
  const {api,apply,staffSub,staffCallbacks}=register();
  vi.stubGlobal('fetch',vi.fn(async()=>{
    for(const id of [2,1]){
      staffSub.value={id};
      staffCallbacks.forEach(fn=>fn());
    }
    return new Response(JSON.stringify({customer_id:'101',level,needs_review:false,updates_pending:false,level_discount_available:true,audit_id:7}));
  }));
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/cart changed|Check the cart|Discount applied/);
  expect(apply).not.toHaveBeenCalled();
});

test('cashier selects market-price merchandise, sends expected level for audit, and tags title with audit id',async()=>{
  const {api,apply}=register();
  const fetchMock=vi.fn(async()=>new Response(JSON.stringify({customer_id:'101',level,needs_review:false,updates_pending:false,level_discount_available:true,audit_id:7})));
  vi.stubGlobal('fetch',fetchMock);
  render(<LevelDiscount api={api} level={level}/>);
  expect(screen.queryByText(/Select: Gift Card/)).toBeNull();
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await waitFor(()=>expect(apply).toHaveBeenCalledOnce());
  expect(fetchMock).toHaveBeenCalledWith('/api/loyalty/pos/customers/101/level-discount',expect.objectContaining({
    method:'POST',
    body:JSON.stringify({line_count:1,level_name:'Gold',discount_bps:500}),
  }));
  expect(apply.mock.calls[0]).toEqual([[{lineItemUuid:'0',lineItemDiscount:{title:'Degen Gold #7',type:'Percentage',amount:'5'}}]]);
  await screen.findByText(/Discount applied/);
});

test.each(['customer','discount','disabled','levelMismatch','staff','connection'])('blocks a changed %s before touching the cart', async change=>{
  const {api,value,apply,staffSub,connectivity}=register();
  vi.stubGlobal('fetch',vi.fn(async()=>{
    if(change==='connection')connectivity.current.value.internetConnected='Disconnected';
    if(change==='customer')value.customer.id=102;
    if(change==='discount')Object.assign(value,{cartDiscount:{amount:1}});
    if(change==='staff')staffSub.value={id:2};
    const respLevel=change==='levelMismatch'?{name:'Silver',percent:2.5}:level;
    return new Response(JSON.stringify({customer_id:'101',level:respLevel,level_discount_available:change!=='disabled',audit_id:7}));
  }));
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/customer, level, or cart changed/);
  expect(apply).not.toHaveBeenCalled();
});

test.each(['closed','held','pending','denied','switched'])('authorization is rechecked before native level discount: %s',async change=>{
  const {api,apply,staffSub,staffCallbacks}=register();
  const data={customer_id:'101',level,level_discount_available:true,needs_review:false,updates_pending:false};
  const transport=vi.fn().mockResolvedValueOnce(new Response(JSON.stringify({...data,audit_id:7})))
    .mockImplementationOnce(async()=>{
      if(change==='switched')for(const id of [2,1]){staffSub.value={id};staffCallbacks.forEach(fn=>fn());}
      return new Response(JSON.stringify({...data,level_discount_available:change!=='closed',
        needs_review:change==='held',updates_pending:change==='pending'}),{status:change==='denied'?401:200});
    });
  vi.stubGlobal('fetch',transport);
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  const button=screen.getByText('Apply 5% to 1 selected');
  button.click();button.click();
  await screen.findByText(/customer, level, or cart changed|Check the cart/);
  expect(transport).toHaveBeenCalledTimes(2);
  expect(transport.mock.calls[1][0]).toBe('/api/loyalty/pos/customers/101?limit=10');
  expect(apply).not.toHaveBeenCalled();
});

test('authorization timeout releases the lock and the late token cannot change the cart',async()=>{
  const {api,apply}=register();
  const fetcher=vi.fn(async()=>new Response(JSON.stringify({customer_id:'101',level,needs_review:false,updates_pending:false,level_discount_available:true,audit_id:7})));
  vi.stubGlobal('fetch',fetcher);
  let finish!:(token:string)=>void;
  api.session.getSessionToken=()=>new Promise<string>(resolve=>{finish=resolve;});
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  const key=cartLockKey(api);
  vi.useFakeTimers();
  try {
    fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
    await vi.advanceTimersByTimeAsync(10001);
    const released=acquireCartDiscountLock(key);
    finish('late-token');
    await vi.advanceTimersByTimeAsync(0);
    expect(released).toBe(true);
    expect(fetcher).not.toHaveBeenCalled();
    expect(apply).not.toHaveBeenCalled();
  } finally {releaseCartDiscountLock(key);vi.useRealTimers();}
});

test('warns when native apply fails or leaves cart unconfirmed, and blocks concurrent discount lock',async()=>{
  const {api,apply}=register({rejectApply:true});
  vi.stubGlobal('fetch',vi.fn(async()=>new Response(JSON.stringify({customer_id:'101',level,needs_review:false,updates_pending:false,level_discount_available:true,audit_id:9}))));
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/Check the cart for applied discounts before trying again/);
  expect(apply).toHaveBeenCalledOnce();
  cleanup();

  // Unconfirmed cart allocation (or unrelated discount title) warns cashier instead of claiming success.
  const r2=register({appliedTitle:'Unrelated Manual Discount'});
  render(<LevelDiscount api={r2.api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/could not be confirmed on every selected line/);
  cleanup();

  // Shared cart discount lock prevents simultaneous reward + level discount.
  const r3=register();
  const key=cartLockKey(r3.api);
  expect(acquireCartDiscountLock(key)).toBe(true);
  try {
    render(<LevelDiscount api={r3.api} level={level}/>);
    fireEvent.click(screen.getByText('Select: Market Box × 1'));
    fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
    await screen.findByText(/Another discount is already being applied/);
    expect(r3.apply).not.toHaveBeenCalled();
  } finally {
    releaseCartDiscountLock(key);
  }
});

test('refuses carts that already have a line discount and handles non-OK server responses',async()=>{
  const discounted=register({existingDiscount:true});
  render(<LevelDiscount api={discounted.api} level={level}/>);
  expect(screen.queryByText(/Apply 5%/)).toBeNull();
  cleanup();

  const {api,apply}=register();
  vi.stubGlobal('fetch',vi.fn(async()=>new Response(JSON.stringify({error:'level_discount_unavailable'}),{status:409})));
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/customer, level, or cart changed/);
  expect(apply).not.toHaveBeenCalled();
});
