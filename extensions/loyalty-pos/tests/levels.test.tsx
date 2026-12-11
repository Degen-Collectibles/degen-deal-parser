import {afterEach,expect,test,vi} from 'vitest';
import {cleanup,fireEvent,render,screen,waitFor} from '@testing-library/preact';
import {acquireCartDiscountLock,cartLockKey,releaseCartDiscountLock} from '../src/discountLock';
import {LevelDiscount} from '../src/LevelDiscount';
import type {ContextApi} from '../src/LoyaltyView';

afterEach(()=>{cleanup();vi.unstubAllGlobals();});
const level={name:'Gold',percent:5};
function register(opts?:{applyMutatesCart?:boolean;appliedTitle?:string;rejectApply?:boolean;existingDiscount?:boolean}){
  const lines=['Market Box','MSRP Pack','Gift Card'].map((title,i)=>({
    uuid:String(i),title,quantity:1,isGiftCard:i===2,
    discounts:opts?.existingDiscount && i===0?[{title:'Existing'}]:[],
    discountAllocations:[],
  }));
  const value={customer:{id:101},cartDiscounts:[],lineItems:lines};
  const apply=vi.fn(async(items:{lineItemUuid:string;lineItemDiscount:{title:string}}[])=>{
    if(opts?.rejectApply)throw Error('native_failed');
    if(opts?.applyMutatesCart!==false){
      for(const item of items){
        const found=value.lineItems.find(l=>l.uuid===item.lineItemUuid);
        if(found)found.discounts.push({title:opts?.appliedTitle ?? item.lineItemDiscount.title} as never);
      }
    }
  });
  const staffSub={value:{id:1},subscribe:()=>()=>{}};
  const api={customer:{id:101},cart:{current:{value,subscribe:()=>()=>{}},bulkSetLineItemDiscounts:apply},
    session:{currentSession:{shopId:1,shopDomain:'test.myshopify.com',userId:1,locationId:1},staffMember:staffSub,getSessionToken:async()=>'test'}} as unknown as ContextApi;
  return {api,value,apply,staffSub};
}

test('cashier selects market-price merchandise, sends expected level for audit, and tags title with audit id',async()=>{
  const {api,apply}=register();
  const fetchMock=vi.fn(async()=>new Response(JSON.stringify({customer_id:'101',level,level_discount_available:true,audit_id:7})));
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

test.each(['customer','discount','disabled','levelMismatch','staff'])('blocks a changed %s before touching the cart', async change=>{
  const {api,value,apply,staffSub}=register();
  vi.stubGlobal('fetch',vi.fn(async()=>{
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

test('warns when native apply fails or leaves cart unconfirmed, and blocks concurrent discount lock',async()=>{
  const {api,apply}=register({rejectApply:true});
  vi.stubGlobal('fetch',vi.fn(async()=>new Response(JSON.stringify({customer_id:'101',level,level_discount_available:true,audit_id:9}))));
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
