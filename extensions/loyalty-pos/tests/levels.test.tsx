import {afterEach,expect,test,vi} from 'vitest';
import {cleanup,fireEvent,render,screen,waitFor} from '@testing-library/preact';
import {LevelDiscount} from '../src/LevelDiscount';
import type {ContextApi} from '../src/LoyaltyView';

afterEach(()=>{cleanup();vi.unstubAllGlobals();});
const level={name:'Gold',percent:5};
function register(){
  const lines=['Market Box','MSRP Pack','Gift Card'].map((title,i)=>({
    uuid:String(i),title,quantity:1,isGiftCard:i===2,discounts:[],discountAllocations:[],
  }));
  const value={customer:{id:101},cartDiscounts:[],lineItems:lines};
  const apply=vi.fn(async()=>{});
  const api={customer:{id:101},cart:{current:{value,subscribe:()=>()=>{}},bulkSetLineItemDiscounts:apply},
    session:{getSessionToken:async()=>'test'}} as unknown as ContextApi;
  return {api,value,apply};
}

test('cashier selects market-price merchandise, records server audit, and leaves MSRP and gift card out',async()=>{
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
    body:JSON.stringify({line_count:1}),
  }));
  expect(apply.mock.calls[0]).toEqual([[{lineItemUuid:'0',lineItemDiscount:{title:'Degen Gold',type:'Percentage',amount:'5'}}]]);
});

test.each(['customer','discount','disabled'])('blocks a changed %s before touching the cart', async change=>{
  const {api,value,apply}=register();
  vi.stubGlobal('fetch',vi.fn(async()=>{
    if(change==='customer')value.customer.id=102;
    if(change==='discount')Object.assign(value,{cartDiscount:{amount:1}});
    return new Response(JSON.stringify({customer_id:'101',level,level_discount_available:change!=='disabled'}));
  }));
  render(<LevelDiscount api={api} level={level}/>);
  fireEvent.click(screen.getByText('Select: Market Box × 1'));
  fireEvent.click(screen.getByText('Apply 5% to 1 selected'));
  await screen.findByText(/customer, level, or cart changed/);
  expect(apply).not.toHaveBeenCalled();
});
