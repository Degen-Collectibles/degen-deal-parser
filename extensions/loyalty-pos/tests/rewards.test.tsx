import {render,screen,fireEvent,waitFor,cleanup} from '@testing-library/preact';
import {afterEach,expect,test,vi} from 'vitest';
import {RewardView,canRedeem,appliedReward} from '../src/RewardView';
import {CartRewards} from '../src/CartRewards';
import type {ContextApi} from '../src/LoyaltyView';
function fixture() {
  const subscribe=()=>()=>{};
  const api={customer:{id:101},session:{currentSession:{shopId:1,userId:42,locationId:2},
    staffMember:{value:{id:7},subscribe},getSessionToken:async()=>'test'},
    connectivity:{current:{value:{internetConnected:'Connected'},subscribe}},
    cart:{current:{value:{customer:{id:101},subtotal:'100.00',cartDiscounts:[] as {amount:number;discountDescription:string}[],
      lineItems:[{uuid:'line',variantId:11,price:100,quantity:1,discounts:[]}]},subscribe},addCartCodeDiscount:vi.fn(async(code:string)=>{api.cart.current.value.cartDiscounts=[{amount:10,discountDescription:code}];})}};
  return api as unknown as ContextApi;
}
const status={customer_id:'101',available_points:500,reserved_points:0,needs_review:false,issuance_enabled:true,
  rewards:[{points:500,discount_cents:1000,minimum_cents:5000}]};
const reply=(body:object)=>new Response(JSON.stringify('redemption_id' in body?{eligible_variant_ids:['gid://shopify/ProductVariant/11'],
  points:500,discount_cents:1000,minimum_cents:5000,...body}:body));
function stubFetch(fetcher:any,custom=false) {
  // Model the register's owned hold for the extra refresh and balance reads.
  let initial= status;
  let pending:any;
  vi.stubGlobal('fetch',async(url:string,options:RequestInit)=>{
    const body=options.body && JSON.parse(String(options.body));
    if(!custom && body?.action==='eligibility')
      return reply({eligible_variant_ids:['gid://shopify/ProductVariant/11'],taxes_included:false});
    if(pending && body?.action==='refresh')return reply(pending);
    if(pending && !body) {
      const points=pending.state==='cancelled'?0:pending.points;
      return reply({...initial,available_points:initial.available_points-points,reserved_points:points,
        balance_points:initial.available_points,pending:points?pending:null});
    }
    const data=await (await fetcher(url,options)).json();
    if(!body)initial=data;
    if(body?.action==='reserve' || body?.action==='cancel')pending={...data,request_key:body.request_key};
    return reply(data);
  });
}
afterEach(()=>{cleanup();vi.unstubAllGlobals();});
test.each([
  ['other register',{reserved_points:500,pending:null}],
  ['missing issuance permission',{issuance_enabled:undefined}],
  ['malformed issuance permission',{issuance_enabled:'true'}],
  ['review',{needs_review:true}],
] as const)('never start a second checkout on %s',async(_,override)=>{
  const api=fixture();
  const fetcher=vi.fn().mockResolvedValue(reply({...status,...override}));stubFetch(fetcher);
  render(<RewardView api={api}/>);
  const button=await screen.findByText('Use 500 points for $10.00 off');
  fireEvent.click(button);
  await new Promise(r=>setTimeout(r,0));
  expect(fetcher).toHaveBeenCalledOnce();
  expect((button as HTMLElement & {disabled:boolean}).disabled || button.hasAttribute('disabled')).toBe(true);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});
test('a temporary basket switch while reserving keeps the hold without adding a discount',async()=>{
  const api=fixture();
  const cart=api.cart!.current;
  let changed!:()=>void;
  cart.subscribe=(fn)=>{changed=()=>fn(cart.value);return ()=>{};};
  const fetcher=vi.fn().mockResolvedValueOnce(reply(status)).mockImplementationOnce(async()=>{
    for (const quantity of [2,1]) {
      cart.value.lineItems[0].quantity=quantity;
      changed();
    }
    return reply({redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)});
  });
  stubFetch(fetcher);
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await screen.findByText(/Reward applied|Cart changed/);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
  expect(await screen.findByText('0 available · 500 reserved')).toBeTruthy();
});
test('cart entry requires an attached customer before fetching rewards',()=>{
  const api=fixture();api.cart!.current.value.customer=undefined;
  const fetcher=vi.fn();stubFetch(fetcher);
  render(<CartRewards api={api as unknown as Parameters<typeof CartRewards>[0]['api']}/>);
  expect(screen.getByText(/Add a customer to this cart/)).toBeTruthy();
  expect(fetcher).not.toHaveBeenCalled();
});
test('cart entry reads the cart customer and rejects a switch during reservation',async()=>{
  const api=fixture();api.customer.id=999;
  let resolve!:(value:Response)=>void;
  const fetcher=vi.fn().mockResolvedValueOnce(reply(status)).mockImplementationOnce(()=>new Promise(r=>{resolve=r;}));
  stubFetch(fetcher);
  render(<CartRewards api={api as unknown as Parameters<typeof CartRewards>[0]['api']}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await waitFor(()=>expect(fetcher).toHaveBeenCalledTimes(2));
  expect(fetcher.mock.calls[0][0]).toContain('/customers/101/rewards');
  api.cart!.current.value.customer!.id=202;
  resolve(reply({redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)}));
  await new Promise(r=>setTimeout(r,0));
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});
test('requires same cart customer, minimum, and no existing discounts',()=>{
  const api=fixture();expect(canRedeem(api,10000)).toBe(true);
  api.cart!.current.value.customer!.id=999;expect(canRedeem(api,10000)).toBe(false);
  api.cart!.current.value.customer!.id=101;api.cart!.current.value.subtotal='99.99';
  expect(canRedeem(api,10000)).toBe(false);
  api.cart!.current.value.subtotal='100.00';
  api.cart!.current.value.lineItems[0].discounts.push({amount:1,discountDescription:'sale'});
  expect(canRedeem(api,10000)).toBe(false);
});
test('rejects fractional-cent exclusions and unsafe subtotals without rounding the basket up',()=>{
  const api=fixture(), cart=api.cart!.current.value;
  cart.subtotal='90071992547409.92';
  expect(canRedeem(api,5000)).toBe(false);
  cart.subtotal='100.01';
  cart.lineItems.push({...cart.lineItems[0],uuid:'gift',isGiftCard:true,price:50.014});
  expect(canRedeem(api,5000)).toBe(false);
  cart.lineItems[1].price=50.01;
  expect(canRedeem(api,5000)).toBe(true);
});
test('rejects fractional-cent discount echoes even when they round to the approved value',()=>{
  const api=fixture(), cart=api.cart!.current.value, line=cart.lineItems[0];
  const {discounts,discountAllocations,taxLines,...merchandise}=line;
  const basis=JSON.stringify({customer:cart.customer,lines:[merchandise]});
  const code='DEGEN-'+'A'.repeat(32);
  const verify=()=>appliedReward(api,code,1000,basis,undefined,'100.00');
  cart.cartDiscounts=[{amount:10.004,discountDescription:code}];
  expect(verify()).toBe(false);
  cart.cartDiscounts=[];
  line.discounts=[{amount:10.004,discountDescription:code}];
  expect(verify()).toBe(false);
  line.discounts=[{amount:0.29,discountDescription:code}];
  expect(appliedReward(api,code,29,basis,undefined,'100.00')).toBe(true);
});
test('gift-card purchases do not count toward the merchandise minimum',()=>{
  const api=fixture();const cart=api.cart!.current.value;
  cart.lineItems.push({...cart.lineItems[0],uuid:'gift',isGiftCard:true,price:100,quantity:1});
  cart.subtotal='199.99';expect(canRedeem(api,10000)).toBe(false);
  cart.subtotal='200.00';expect(canRedeem(api,10000)).toBe(true);
  cart.lineItems[1].price=undefined;expect(canRedeem(api,10000)).toBe(false);
});
test('reserves before applying single-use code and never sends price or points',async()=>{
  const api=fixture();const fetcher=vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)}));stubFetch(fetcher);
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await waitFor(()=>expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledWith('DEGEN-'+'A'.repeat(32)));
  expect(Object.keys(JSON.parse(fetcher.mock.calls[1][1].body)).sort()).toEqual(['action','request_key','reward_points','variant_ids']);
  expect(await screen.findByText(/Reward applied/)).toBeTruthy();
  expect(screen.getByText('0 available · 500 reserved')).toBeTruthy();
});
test('catalog reward verifies the exact net subtotal and eligible line allocation',async()=>{
  const api=fixture(), cart=api.cart!.current.value, line=cart.lineItems[0];
  const code='DEGEN-'+'A'.repeat(32);
  line.price=25;line.quantity=5;cart.subtotal='125.00';
  const {discounts,discountAllocations,taxLines,...merchandise}=line;
  const basis=JSON.stringify({customer:cart.customer,lines:[merchandise]});
  const verify=()=>appliedReward(api,code,2500,basis,['gid://shopify/ProductVariant/11'],'125.00');
  cart.subtotal='100.00';
  line.discounts=[{amount:25,discountDescription:code}];
  line.discountAllocations=[{allocatedAmount:{amount:'25.00',currencyCode:'USD'}}];
  expect(verify()).toBe(true);
  cart.subtotal='99.99';expect(verify()).toBe(false);
  cart.subtotal='100.00';line.discountAllocations[0].allocatedAmount.amount='24.99';
  expect(verify()).toBe(false);
  line.discountAllocations[0].allocatedAmount.amount='25.00';
  line.discounts[0].discountDescription='OTHER';expect(verify()).toBe(false);
  line.discounts[0].discountDescription=code;
  expect(appliedReward(api,code,2500,basis,[],'125.00')).toBe(false);
});
test('a confirmed cancel frees the points, clears the cart discount and allows a new redeem',async()=>{
  const api=fixture();
  const remove=vi.fn(async()=>{api.cart!.current.value.cartDiscounts=[];});
  (api.cart as unknown as {removeCartDiscount:typeof remove}).removeCartDiscount=remove;
  const code='DEGEN-'+'A'.repeat(32);
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status))
    .mockResolvedValueOnce(reply({redemption_id:1,state:'ready',code}))
    .mockResolvedValueOnce(reply({redemption_id:1,state:'cancelled',code:null})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  expect(await screen.findByText(/Reward applied/)).toBeTruthy();
  fireEvent.click(screen.getByText('Cancel this reward'));
  expect(await screen.findByText('Reward cancelled. The points are available again.')).toBeTruthy();
  expect(remove).toHaveBeenCalledOnce();
  expect(screen.getByText('500 available · 0 reserved')).toBeTruthy();
  expect(screen.queryByText('Cancel this reward')).toBeNull();
  expect(screen.getByText('Use 500 points for $10.00 off').hasAttribute('disabled')).toBe(false);
});
test('an unconfirmed cancel keeps the hold and asks for review',async()=>{
  const api=fixture();
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status))
    .mockResolvedValueOnce(reply({redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)}))
    .mockResolvedValueOnce(reply({redemption_id:1,state:'review',code:null,can_cancel:true})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  expect(await screen.findByText(/Reward applied/)).toBeTruthy();
  fireEvent.click(screen.getByText('Cancel this reward'));
  expect(await screen.findByText(/Cancellation needs review/)).toBeTruthy();
  expect(screen.getByText('0 available · 500 reserved')).toBeTruthy();
});
test('redeem works when the runtime has no crypto.randomUUID',async()=>{
  const {newRequestKey}=await import('../src/RewardView');
  vi.stubGlobal('crypto',{getRandomValues:(bytes:Uint8Array)=>bytes.fill(171)});
  expect(newRequestKey()).toBe('ab'.repeat(16));
  vi.stubGlobal('crypto',undefined);
  expect(newRequestKey()).toMatch(/^[0-9a-f]{32}$/);
});
test('cart changed during reservation never receives the code',async()=>{
  const api=fixture();let resolve!:(value:Response)=>void;
  const fetcher=vi.fn().mockResolvedValueOnce(reply(status)).mockImplementationOnce(()=>new Promise(r=>{resolve=r;}));
  stubFetch(fetcher);render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await waitFor(()=>expect(fetcher).toHaveBeenCalledTimes(2));
  api.cart!.current.value.customer!.id=999;
  resolve(reply({redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)}));
  await screen.findByText(/Cart changed/);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});
test('uncertain request retries with same idempotency key',async()=>{
  const api=fixture();const fetcher=vi.fn().mockResolvedValueOnce(reply(status))
    .mockRejectedValueOnce(Error('Network failed')).mockResolvedValueOnce(reply({redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)}));
  stubFetch(fetcher);render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await screen.findByText('Network failed');
  fireEvent.click(screen.getByText('Use 500 points for $10.00 off'));
  await waitFor(()=>expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledOnce());
  expect(fetcher.mock.calls[1][1].body).toBe(fetcher.mock.calls[2][1].body);
});

test('waits for delayed cart confirmation before announcing success',async()=>{
  const api=fixture();
  vi.mocked(api.cart!.addCartCodeDiscount).mockImplementation(async code=>{
    setTimeout(()=>{api.cart!.current.value.cartDiscounts=[{amount:10,discountDescription:code}];},200);
  });
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await waitFor(()=>expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledOnce());
  expect(screen.queryByText(/Reward applied/)).toBeNull();
  expect(await screen.findByText(/Reward applied/)).toBeTruthy();
});
test('cart changes during application cannot announce success',async()=>{
  const api=fixture();
  vi.mocked(api.cart!.addCartCodeDiscount).mockImplementation(async()=>{api.cart!.current.value.customer!.id=999;});
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  expect(await screen.findByText(/Discount could not be verified/)).toBeTruthy();
  expect(screen.queryByText(/Reward applied/)).toBeNull();
});
test('paused issuance keeps an existing reward visible for recovery',async()=>{
  const api=fixture();
  stubFetch(vi.fn().mockResolvedValueOnce(reply({...status,issuance_enabled:false,
    pending:{redemption_id:1,state:'ready',request_key:'existing_request_001',points:500,discount_cents:1000,minimum_cents:5000}})));
  render(<RewardView api={api}/>);
  expect(await screen.findByText('Check redemption')).toBeTruthy();
  expect(screen.getByText('Use 500 points for $10.00 off').hasAttribute('disabled')).toBe(true);
});

test('incorrect applied discount never produces a success message',async()=>{
  const api=fixture();
  vi.mocked(api.cart!.addCartCodeDiscount).mockImplementation(async code=>{
    api.cart!.current.value.cartDiscounts=[{amount:20,discountDescription:code}];
  });
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32)})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  // The message appears after a 3-second verification window; leave headroom on slow machines.
  expect(await screen.findByText(/Discount could not be verified/,{}, {timeout:8000})).toBeTruthy();
  expect(screen.queryByText(/Reward applied/)).toBeNull();
},12000);
test('another-register hold explains where to recover it',async()=>{
  stubFetch(vi.fn().mockResolvedValueOnce(reply({...status,reserved_points:500,available_points:0,pending:null})));
  render(<RewardView api={fixture()}/>);
  expect(await screen.findByText(/Points are reserved on another register/)).toBeTruthy();
});

test('custom-sale carts reject services even when merchandise reaches the minimum',()=>{
  const api=fixture();const cart=api.cart!.current.value;
  cart.lineItems[0].price=99.99;
  cart.lineItems.push({...cart.lineItems[0],uuid:'service',variantId:12,price:100});
  cart.lineItems.push({...cart.lineItems[0],uuid:'custom',variantId:undefined,price:100});
  cart.subtotal='299.99';
  expect(canRedeem(api,10000,['gid://shopify/ProductVariant/11'])).toBe(false);
  cart.lineItems[0].price=100;cart.subtotal='300.00';
  expect(canRedeem(api,10000,['gid://shopify/ProductVariant/11'])).toBe(false);
});

test('an ineligible preflight never reserves points or applies a code',async()=>{
  const api=fixture();const cart=api.cart!.current.value;
  cart.lineItems[0].price=40;
  cart.lineItems.push({...cart.lineItems[0],uuid:'service',variantId:12,price:60});
  const fetcher=vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply({
    eligible_variant_ids:['gid://shopify/ProductVariant/11'],taxes_included:false}));
  vi.stubGlobal('fetch',fetcher);render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  expect(await screen.findByText(/At least \$50\.00 of eligible physical merchandise/)).toBeTruthy();
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(JSON.parse(fetcher.mock.calls[1][1].body).action).toBe('eligibility');
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});

test('a cart change during preflight cannot reserve points',async()=>{
  const api=fixture();let resolve!:(value:Response)=>void;
  const fetcher=vi.fn().mockResolvedValueOnce(reply(status)).mockImplementationOnce(()=>new Promise(r=>{resolve=r;}));
  vi.stubGlobal('fetch',fetcher);render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  await waitFor(()=>expect(fetcher).toHaveBeenCalledTimes(2));
  api.cart!.current.value.customer!.id=202;
  resolve(reply({eligible_variant_ids:['gid://shopify/ProductVariant/11'],taxes_included:false}));
  expect(await screen.findByText(/Cart changed. Check the cart/)).toBeTruthy();
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});

test('changed server eligibility between preflight and reserve cannot apply',async()=>{
  const api=fixture();stubFetch(vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32),eligible_variant_ids:['gid://shopify/ProductVariant/12']})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 500 points for $10.00 off'));
  expect(await screen.findByText(/Eligibility changed/)).toBeTruthy();
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});

test('hung token times out and late resolution cannot fetch',async()=>{
  const api=fixture();let resolve!:(value:string)=>void;
  api.session.getSessionToken=()=>new Promise(r=>{resolve=r;});
  const fetcher=vi.fn();stubFetch(fetcher);vi.useFakeTimers();
  try {
    render(<RewardView api={api}/>);
    await vi.advanceTimersByTimeAsync(45001);
    expect(screen.getByText(/Reward request timed out/)).toBeTruthy();
    resolve('late-token');await vi.advanceTimersByTimeAsync(1);
    expect(fetcher).not.toHaveBeenCalled();
  } finally {vi.useRealTimers();}
});

test('hung discount releases busy state without a second application',async()=>{
  const api=fixture();let resolve!:()=>void;
  vi.mocked(api.cart!.addCartCodeDiscount).mockImplementation(()=>new Promise<void>(r=>{resolve=r;}));
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValue(reply({
    redemption_id:1,state:'ready',can_cancel:true,code:'DEGEN-'+'A'.repeat(32)})));
  render(<RewardView api={api}/>);
  const button=await screen.findByText('Use 500 points for $10.00 off');vi.useFakeTimers();
  try {
    fireEvent.click(button);await vi.advanceTimersByTimeAsync(3001);
    expect(screen.getByText(/Discount application timed out/)).toBeTruthy();
    expect(screen.getByText('Check redemption').hasAttribute('disabled')).toBe(false);
    expect(screen.getByText('Cancel this reward').hasAttribute('disabled')).toBe(false);
    fireEvent.click(button);expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledOnce();
    resolve();await vi.advanceTimersByTimeAsync(1);
    expect(screen.queryByText(/Reward applied/)).toBeNull();
    expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledOnce();
  } finally {vi.useRealTimers();}
});

test('custom sales qualify alone or alongside catalog merchandise, but not below minimum',()=>{
  const api=fixture();const cart=api.cart!.current.value;
  cart.lineItems[0].variantId=undefined;
  expect(canRedeem(api,10000,[])).toBe(true);
  cart.subtotal='99.99';cart.lineItems[0].price=99.99;
  expect(canRedeem(api,10000,[])).toBe(false);
  cart.lineItems[0].price=50;cart.subtotal='100.00';
  cart.lineItems.push({...cart.lineItems[0],uuid:'catalog',variantId:11});
  expect(canRedeem(api,10000,['gid://shopify/ProductVariant/11'])).toBe(true);
  cart.lineItems.push({...cart.lineItems[0],uuid:'gift',isGiftCard:true});
  cart.subtotal='150.00';
  expect(canRedeem(api,10000,['gid://shopify/ProductVariant/11'])).toBe(false);
});

test('custom-only reward waits for the cashier and verifies explicit custom scope',async()=>{
  const api=fixture();api.cart!.current.value.lineItems[0].variantId=undefined;
  const code='DEGEN-'+'B'.repeat(32);
  const fetcher=vi.fn().mockResolvedValueOnce(reply(status))
    .mockResolvedValueOnce(reply({eligible_variant_ids:[],custom_sales:true,taxes_included:false}))
    .mockResolvedValueOnce(reply({redemption_id:1,state:'ready',code,eligible_variant_ids:[],custom_sales:true}));
  stubFetch(fetcher,true);render(<RewardView api={api}/>);
  const button=await screen.findByText('Use 500 points for $10.00 off');
  expect(fetcher).toHaveBeenCalledTimes(1);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
  fireEvent.click(button);
  expect(await screen.findByText(/Reward applied/)).toBeTruthy();
  expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledExactlyOnceWith(code);
  expect(JSON.parse(fetcher.mock.calls[1][1].body)).toEqual({action:'eligibility',variant_ids:[],custom_sales:true});
  expect(JSON.parse(fetcher.mock.calls[2][1].body)).toMatchObject({action:'reserve',variant_ids:[],custom_sales:true});
});
const three={...status,available_points:600,rewards:[{points:1000,discount_cents:2500,minimum_cents:12500},
  {points:250,discount_cents:500,minimum_cents:2500},{points:500,discount_cents:1000,minimum_cents:5000}]};
test('offers each reward only when the points and the cart both cover it',async()=>{
  const api=fixture();api.cart!.current.value.subtotal='40.00';
  stubFetch(vi.fn().mockResolvedValueOnce(reply(three)));
  render(<RewardView api={api}/>);
  // $40 cart, 600 points: only the 250-point reward fits.
  expect((await screen.findByText('Use 250 points for $5.00 off')).hasAttribute('disabled')).toBe(false);
  expect(screen.getByText('Use 500 points for $10.00 off').hasAttribute('disabled')).toBe(true);
  expect(screen.getByText('Use 1000 points for $25.00 off').hasAttribute('disabled')).toBe(true);
  expect(screen.getByText('250 points = $5.00 off $25.00+')).toBeTruthy();
  expect(screen.getByText('1000 points = $25.00 off $125.00+')).toBeTruthy();
  // Smallest first, whatever order the server sent.
  expect(screen.getAllByText(/^Use \d+ points for/).map(b=>b.textContent)).toEqual(
    ['Use 250 points for $5.00 off','Use 500 points for $10.00 off','Use 1000 points for $25.00 off']);
});
test('the chosen reward is the one reserved, applied and held',async()=>{
  const api=fixture();
  vi.mocked(api.cart!.addCartCodeDiscount).mockImplementation(async code=>{
    api.cart!.current.value.cartDiscounts=[{amount:5,discountDescription:code}];});
  const fetcher=vi.fn().mockResolvedValueOnce(reply(three)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32),points:250,discount_cents:500,minimum_cents:2500}));
  stubFetch(fetcher);
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 250 points for $5.00 off'));
  expect(await screen.findByText(/Reward applied/)).toBeTruthy();
  expect(JSON.parse(fetcher.mock.calls[1][1].body).reward_points).toBe(250);
  expect(screen.getByText('350 available · 250 reserved')).toBeTruthy();
  // Once one reward is held, the other rewards are no longer offered for this checkout.
  expect(screen.queryByText('Use 500 points for $10.00 off')).toBeNull();
  expect(screen.queryByText('Use 1000 points for $25.00 off')).toBeNull();
});
test('a reply with different terms than the chosen reward is never applied',async()=>{
  const api=fixture();
  stubFetch(vi.fn().mockResolvedValueOnce(reply(three)).mockResolvedValueOnce(reply({
    redemption_id:1,state:'ready',code:'DEGEN-'+'A'.repeat(32),points:500,discount_cents:1000,minimum_cents:5000})));
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText('Use 250 points for $5.00 off'));
  expect(await screen.findByText(/Reward terms changed/)).toBeTruthy();
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});
test('terms above the 20% cap, or duplicated, are refused',async()=>{
  stubFetch(vi.fn().mockResolvedValueOnce(reply({...status,rewards:[{points:500,discount_cents:1000,minimum_cents:4999}]})));
  render(<RewardView api={fixture()}/>);
  expect(await screen.findByText('Invalid reward terms.')).toBeTruthy();
  cleanup();
  stubFetch(vi.fn().mockResolvedValueOnce(reply({...status,rewards:[status.rewards[0],status.rewards[0]]})));
  render(<RewardView api={fixture()}/>);
  expect(await screen.findByText('Invalid reward terms.')).toBeTruthy();
});

const ready={...status.rewards[0],redemption_id:17,state:'ready',code:'DEGEN-'+'F'.repeat(32)};
const use500='Use 500 points for $10.00 off';
const eligible={eligible_variant_ids:['gid://shopify/ProductVariant/11'],taxes_included:false};

test.each(['cancel','refund','wrong id','wrong code','wrong terms','wrong variants','grant','other session',
  'funding','wrong member','late cancellation','unknown'] as const)('no application on stale ready response: %s',async change=>{
  const api=fixture();
  const actions:string[]=[];
  let key='';
  vi.stubGlobal('fetch',vi.fn(async(_url:string,opts:RequestInit)=>{
    const body=opts.body?JSON.parse(String(opts.body)):{action:'overview'};
    actions.push(body.action);
    if(actions.length===1)return reply(status);
    if(body.action==='eligibility')return reply(eligible);
    if(body.action==='reserve'){key=body.request_key;return reply(ready);}
    if(body.action==='refresh') {
      expect(body).toEqual({action:'refresh',redemption_id:17});
      if(change==='unknown')throw Error('Transport unavailable');
      if(change==='refund')return new Response('{"error":"insufficient_points"}',{status:409});
      if(change==='cancel')return reply({...ready,state:'cancelled',code:null});
      if(change==='wrong id')return reply({...ready,redemption_id:18});
      if(change==='wrong code')return reply({...ready,code:'DEGEN-'+'A'.repeat(32)});
      if(change==='wrong terms')return reply({...ready,points:250});
      if(change==='wrong variants')return reply({...ready,eligible_variant_ids:[]});
      return reply(ready);
    }
    return reply({...status,available_points:0,reserved_points:500,balance_points:change==='funding'?499:500,
      customer_id:change==='wrong member'?'102':'101',issuance_enabled:change!=='grant',
      pending:change==='late cancellation'?null:{...ready,request_key:change==='other session'?'other':key}});
  }));
  render(<RewardView api={api}/>);
  const use=await screen.findByText(use500);
  use.click();use.click();
  await screen.findByText(change==='wrong member'?/Cannot confirm the balance/:
    /Reward changed|Reward could not|Transport unavailable/);
  expect(actions.slice(0,4)).toEqual(['overview','eligibility','reserve','refresh']);
  expect(actions.filter(a=>a==='reserve')).toHaveLength(1);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
  expect(screen.queryByText(/Reward applied/)).toBeNull();
  expect(screen.getByText('Check redemption')).toBeTruthy();
  expect(actions).not.toContain('cancel');
});

test('an overview from a previous visit cannot replace another register’s hold',async()=>{
  const api=fixture();
  const cart=api.cart!.current;
  let notify!:()=>void;
  cart.subscribe=fn=>{notify=()=>fn(cart.value);return ()=>{};};
  let release!:(response:Response)=>void;
  const transport=vi.fn().mockImplementationOnce(()=>new Promise<Response>(done=>{release=done;}))
    .mockResolvedValueOnce(reply({...status,available_points:100,reserved_points:500,pending:null}));
  vi.stubGlobal('fetch',transport);
  render(<RewardView api={api}/>);
  await waitFor(()=>expect(transport).toHaveBeenCalledOnce());
  for(const quantity of [2,1]){cart.value.lineItems[0].quantity=quantity;notify();}
  release(reply({...status,available_points:600}));
  await screen.findByText('100 available · 500 reserved');
  expect(screen.queryByText('600 available · 0 reserved')).toBeNull();
  fireEvent.click(screen.getByText(use500));
  expect(transport).toHaveBeenCalledTimes(2);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});

test('failed funding check followed by double cancel reads back the actual balance',async()=>{
  const api=fixture();
  const transport=vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply(eligible))
    .mockResolvedValueOnce(reply(ready)).mockResolvedValueOnce(new Response('{}',{status:409}))
    .mockResolvedValueOnce(reply({...ready,state:'cancelled',code:null}))
    .mockResolvedValueOnce(reply({...status,available_points:0}));
  vi.stubGlobal('fetch',transport);
  render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText(use500));
  await screen.findByText(/Reward could not be confirmed/);
  const cancel=screen.getByText('Cancel this reward');
  cancel.click();cancel.click();
  await screen.findByText('0 available · 0 reserved');
  expect(transport.mock.calls.filter(([,o])=>o?.body && JSON.parse(o.body).action==='cancel')).toHaveLength(1);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});

test('unmount aborts the last request and a late success cannot apply',async()=>{
  const api=fixture();
  let finish!:(r:Response)=>void;
  const transport=vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply(eligible))
    .mockResolvedValueOnce(reply(ready)).mockImplementationOnce(()=>new Promise<Response>(done=>{finish=done;}));
  vi.stubGlobal('fetch',transport);
  const view=render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText(use500));
  await waitFor(()=>expect(transport).toHaveBeenCalledTimes(4));
  view.unmount();
  expect(transport.mock.calls[3][1].signal.aborted).toBe(true);
  finish(reply(ready));
  await new Promise(r=>setTimeout(r,0));
  expect(transport).toHaveBeenCalledTimes(4);
  expect(api.cart!.addCartCodeDiscount).not.toHaveBeenCalled();
});

test('a remounted modal cannot cancel while a native application is unresolved',async()=>{
  const api=fixture();
  let finish!:()=>void;
  vi.mocked(api.cart!.addCartCodeDiscount).mockImplementation(()=>new Promise<void>(done=>{finish=done;}));
  stubFetch(vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply(ready)));
  const first=render(<RewardView api={api}/>);
  fireEvent.click(await screen.findByText(use500));
  await waitFor(()=>expect(api.cart!.addCartCodeDiscount).toHaveBeenCalledOnce());
  first.unmount();
  const transport=vi.fn().mockResolvedValueOnce(reply({...status,available_points:0,reserved_points:500,
    pending:{...ready,code:undefined,request_key:'previous-request-id'}}));
  vi.stubGlobal('fetch',transport);
  try {
    render(<RewardView api={api}/>);
    fireEvent.click(await screen.findByText('Cancel this reward'));
    await screen.findByText(/Discount application is still pending/);
    expect(transport).toHaveBeenCalledOnce();
  } finally {finish();await new Promise(r=>setTimeout(r,0));}
});
