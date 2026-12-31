import {render,screen,waitFor,cleanup,fireEvent} from '@testing-library/preact';
import {afterEach,beforeEach,expect,test,vi} from 'vitest';
import {MemberScan,REPLAY_MS,type ScanApi} from '../src/MemberScan';

const CODE='DGR1'+'A'.repeat(26);
type Scan={data?:string;source?:string};
function fixture(sources:string[]=['external'],previous:Scan={}) {
  const listeners=new Set<(value:Scan)=>void>();
  const data={value:previous,subscribe(fn:(value:Scan)=>void){listeners.add(fn);return ()=>listeners.delete(fn);}};
  const cartState={customer:undefined as {id:number}|undefined,lineItems:[{uuid:'original',quantity:1}]};
  const changes=new Set<(cart:typeof cartState)=>void>();
  const api={
    scanner:{scannerData:{current:data},sources:{current:{value:sources,subscribe:()=>()=>{}}},
      showCameraScanner:vi.fn(),hideCameraScanner:vi.fn()},
    session:{currentSession:{shopId:1,userId:42,locationId:2,shopDomain:'synthetic.myshopify.com'},
      staffMember:{value:{id:7},subscribe:()=>()=>{}},getSessionToken:vi.fn(async()=>'test-token')},
    connectivity:{current:{value:{internetConnected:'Connected'},subscribe:()=>()=>{}}},
    cart:{current:{value:cartState,subscribe(fn:(cart:typeof cartState)=>void){changes.add(fn);return ()=>changes.delete(fn);}},
      setCustomer:vi.fn(async(customer:{id:number})=>{cartState.customer=customer;})},
  };
  const scan=(value:string)=>{data.value={data:value,source:'external'};listeners.forEach(fn=>fn(data.value));};
  const replay=()=>listeners.forEach(fn=>fn(data.value));
  return {api:api as unknown as ScanApi,raw:api,scan,replay,listeners,changes};
}
const reply=(body:object,status=200)=>new Response(JSON.stringify(body),{status});
let now=1_000_000;
const open=()=>{now+=REPLAY_MS+1;};
beforeEach(()=>{vi.spyOn(Date,'now').mockImplementation(()=>now);});
afterEach(()=>{cleanup();vi.unstubAllGlobals();});

test('a scanned card is looked up with the register token and attached to the cart',async()=>{
  const f=fixture();const fetcher=vi.fn(async(..._args:unknown[])=>reply({customer_id:'101'}));vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();
  f.scan(CODE);
  await waitFor(()=>expect(f.raw.cart.setCustomer).toHaveBeenCalledWith({id:101}));
  const [url,options]=fetcher.mock.calls[0] as [string,RequestInit];
  expect(url).toBe('/api/loyalty/pos/member-codes/resolve');
  expect(options.method).toBe('POST');
  expect(options.credentials).toBe('omit');
  expect((options.headers as Record<string,string>).Authorization).toBe('Bearer test-token');
  expect(JSON.parse(options.body as string)).toEqual({code:CODE});
  expect(await screen.findByText('Customer added to the cart.')).toBeTruthy();
  expect(screen.getByText(/didn’t apply a reward.*save their points/)).toBeTruthy();
  expect(screen.getByText(/tap a cart item and choose Redeem rewards/)).toBeTruthy();
  expect(screen.getByText(/One points reward per sale. No other discounts/)).toBeTruthy();
  f.scan('DGR1'+'B'.repeat(26));
  await new Promise(r=>setTimeout(r,0));
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(fetcher.mock.calls[1][0]).toBe(url);
  expect(f.raw.cart.setCustomer).toHaveBeenCalledTimes(1);
});
test('a matching member can continue without setting the customer again',async()=>{
  const f=fixture(); f.raw.cart.current.value.customer={id:101};
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  expect(await screen.findByText(/already on the cart/)).toBeTruthy();
  expect(screen.getByText(/choose Redeem rewards/)).toBeTruthy();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  f.raw.cart.current.value.customer={id:102};
  f.changes.forEach(change=>change(f.raw.cart.current.value));
  expect(await screen.findByText(/customer on the cart changed/)).toBeTruthy();
  expect(screen.queryByText(/choose Redeem rewards/)).toBeNull();
});
test('another card needs explicit confirmation and can be declined',async()=>{
  const f=fixture(); f.raw.cart.current.value.customer={id:100};
  const fetcher=vi.fn(async()=>reply({customer_id:'101'}));vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  expect(await screen.findByText(/different customer/)).toBeTruthy();
  f.scan('DGR1'+'B'.repeat(26));
  fireEvent.click(screen.getByText('Keep current customer'));
  expect(await screen.findByText(/Scan the code/)).toBeTruthy();
  expect(fetcher).toHaveBeenCalledOnce();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  expect(f.raw.cart.current.value.customer.id).toBe(100);
});
test.each(['cart','legacy','level','allocation'])('a scan cannot transfer a discounted sale to a new customer (%s)',async kind=>{
  const f=fixture(),cart=f.raw.cart.current.value;
  cart.customer={id:100};
  const discount={discountDescription:'DEGEN-'+'A'.repeat(32),amount:5};
  if(kind==='cart')Object.assign(cart,{cartDiscounts:[discount]});
  if(kind==='legacy')Object.assign(cart,{cartDiscount:discount});
  if(kind==='level')Object.assign(cart.lineItems[0],{discounts:[{discountDescription:'Degen Silver #42',amount:2.5}]});
  if(kind==='allocation')Object.assign(cart.lineItems[0],{discountAllocations:[{allocatedAmount:{amount:'5.00',currencyCode:'USD'}}]});
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  expect(await screen.findByText(/Cannot switch customers/)).toBeTruthy();
  expect(screen.queryByText('Switch to scanned customer')).toBeNull();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  expect(cart.customer.id).toBe(100);
});
test('a guest cart can still get a customer with an ordinary promotion but not a leftover reward',async()=>{
  const f=fixture(),cart=f.raw.cart.current.value;
  const discount={discountDescription:'DEGEN-'+'A'.repeat(32),amount:5};
  Object.assign(cart,{cartDiscounts:[discount]});
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  expect(await screen.findByText(/Cannot switch customers/)).toBeTruthy();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  discount.discountDescription='WINTERSALE';
  f.scan(CODE);
  expect(await screen.findByText('Customer added to the cart.')).toBeTruthy();
  expect(f.raw.cart.setCustomer).toHaveBeenCalledOnce();
});
test('the register cannot change the customer after checkout has locked the cart',async()=>{
  const f=fixture();
  Object.assign(f.raw.cart.current.value,{editable:false});
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  expect(await screen.findByText(/cannot be edited/)).toBeTruthy();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test.each(['card','cart','connection'])('switch fails closed if %s changes during confirmation',async change=>{
  const f=fixture(); f.raw.cart.current.value.customer={id:100};
  vi.stubGlobal('fetch',vi.fn().mockResolvedValueOnce(reply({customer_id:'101'})).mockResolvedValueOnce(reply({customer_id:'102'})));
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  const confirm=await screen.findByText('Switch to scanned customer');
  if (change==='cart') f.raw.cart.current.value.customer={id:103};
  if (change==='connection') f.raw.connectivity.current.value.internetConnected='Disconnected';
  fireEvent.click(confirm);
  expect(await screen.findByText(change==='connection'?/scanning is unavailable/:/could not attach/)).toBeTruthy();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('a scan left over from before the screen opened is never attached',async()=>{
  const f=fixture(['external'],{data:CODE,source:'external'});const fetcher=vi.fn();vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);
  f.replay();                       // same object redelivered on open
  f.scan(CODE);                     // new object, but still inside the replay window
  await new Promise(r=>setTimeout(r,0));
  expect(fetcher).not.toHaveBeenCalled();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('the scan that was already on screen at open is ignored even later',async()=>{
  const f=fixture(['external'],{data:CODE,source:'external'});const fetcher=vi.fn();vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();
  f.replay();
  f.scan(CODE); // Same cached payload in a fresh native object.
  await new Promise(r=>setTimeout(r,0));
  expect(fetcher).not.toHaveBeenCalled();
});
test('anything that is not a rewards card is rejected without a request',async()=>{
  const f=fixture();const fetcher=vi.fn();vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();
  for (const value of ['012345678905','https://example.com/'+CODE,CODE.toLowerCase(),CODE+'A','gid://shopify/Customer/101']) f.scan(value);
  expect(await screen.findByText('That is not a Degen Rewards card.')).toBeTruthy();
  expect(fetcher).not.toHaveBeenCalled();
  // The camera view covers the message, so a rejected code must close it.
  expect(f.raw.scanner.hideCameraScanner).toHaveBeenCalled();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('an inactive card, a bad reply and a failed attach each leave the cart alone or say so',async()=>{
  const f=fixture();
  const fetcher=vi.fn().mockResolvedValueOnce(reply({error:'unknown_code'},404))
    .mockResolvedValueOnce(reply({customer_id:'0'}))
    .mockResolvedValueOnce(reply({error:'rate_limited'},429))
    .mockResolvedValueOnce(reply({customer_id:101}))
    .mockImplementation(async()=>reply({customer_id:'101'}));
  vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();
  f.scan(CODE);expect(await screen.findByText(/This card is not active/)).toBeTruthy();
  f.scan(CODE);expect(await screen.findByText(/scanning is unavailable/)).toBeTruthy();
  f.scan(CODE);expect(await screen.findByText(/wait a minute/)).toBeTruthy();
  f.scan(CODE);expect(await screen.findByText(/scanning is unavailable/)).toBeTruthy();
  expect(fetcher).toHaveBeenCalledTimes(4);
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  f.raw.cart.setCustomer.mockRejectedValueOnce(new Error('native'));
  f.scan(CODE);expect(await screen.findByText(/could not attach this customer/)).toBeTruthy();
});
test('a second scan during a lookup is ignored',async()=>{
  const f=fixture();let resolve!:(value:Response)=>void;
  const fetcher=vi.fn(async(_url:string,_options:RequestInit)=>reply({customer_id:'101'}))
    .mockImplementationOnce(()=>new Promise<Response>(r=>{resolve=r;}));vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();
  f.scan(CODE);await waitFor(()=>expect(fetcher).toHaveBeenCalledTimes(1));
  f.scan('DGR1'+'B'.repeat(26));
  resolve(reply({customer_id:'101'}));
  await waitFor(()=>expect(f.raw.cart.setCustomer).toHaveBeenCalledTimes(1));
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(fetcher.mock.calls.map(([,opt])=>JSON.parse(String(opt.body)).code)).toEqual([CODE,CODE]);
});
test.each(['user','staff','location','shop','cart'])('a delayed scan cannot cross a %s change',async change=>{
  const f=fixture();
  let finish!:(response:Response)=>void;
  const fetcher=vi.fn(()=>new Promise<Response>(r=>{finish=r;}));
  vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  await waitFor(()=>expect(fetcher).toHaveBeenCalledOnce());
  const session=f.raw.session;
  if(change==='user')session.currentSession.userId++;
  if(change==='staff')session.staffMember.value.id++;
  if(change==='location')session.currentSession.locationId++;
  if(change==='shop')session.currentSession.shopDomain='other.myshopify.com';
  if(change==='cart')f.raw.cart.current.value.lineItems[0].uuid='new-cart';
  finish(reply({customer_id:'101'}));
  await waitFor(()=>expect(screen.queryByText('Looking up the card…')).toBeNull());
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  expect(screen.queryByText('Customer added to the cart.')).toBeNull();
});
test('a temporary cart switch invalidates an unfinished scan',async()=>{
  const f=fixture();
  vi.stubGlobal('fetch',vi.fn(async()=>{
    for (const uuid of ['changed','original']) {
      f.raw.cart.current.value.lineItems[0].uuid=uuid;
      f.changes.forEach(fn=>fn(f.raw.cart.current.value));
    }
    return reply({customer_id:'101'});
  }));
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  await screen.findByText(/added to the cart|scanning is unavailable|could not attach/);
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('replacement confirmation belongs to the same cashier and cart',async()=>{
  const f=fixture();f.raw.cart.current.value.customer={id:100};
  const fetcher=vi.fn(async()=>reply({customer_id:'101'}));vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  const button=await screen.findByText('Switch to scanned customer');
  f.raw.session.staffMember.value.id++;
  fireEvent.click(button);
  await waitFor(()=>expect(screen.queryByText('Looking up the card…')).toBeNull());
  expect(fetcher).toHaveBeenCalledOnce();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('closing during token lookup does not send the member code',async()=>{
  const f=fixture();let finish!:(token:string)=>void;
  f.raw.session.getSessionToken.mockImplementationOnce(()=>new Promise<string>(r=>{finish=r;}));
  const fetcher=vi.fn(async()=>reply({customer_id:'101'}));vi.stubGlobal('fetch',fetcher);
  const view=render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  await waitFor(()=>expect(f.raw.session.getSessionToken).toHaveBeenCalledOnce());
  view.unmount();finish('test-token');
  await new Promise(r=>setTimeout(r,0));
  expect(fetcher).not.toHaveBeenCalled();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('a cashier can explicitly reopen the camera to rescan its previous card',async()=>{
  const f=fixture(['camera'],{data:CODE,source:'camera'});
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  render(<MemberScan api={f.api}/>);open();
  fireEvent.click(screen.getByText('Use camera'));
  f.scan(CODE);
  expect(await screen.findByText('Customer added to the cart.')).toBeTruthy();
});

test('a slow lookup cannot overwrite a customer selected in the meantime',async()=>{
  const f=fixture();f.raw.cart.current.value.customer={id:100};
  let finish!:(value:Response)=>void;
  const fetcher=vi.fn(()=>new Promise<Response>(r=>{finish=r;}));vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  await waitFor(()=>expect(fetcher).toHaveBeenCalledOnce());
  f.raw.cart.current.value.customer={id:102};
  finish(reply({customer_id:'101'}));
  expect(await screen.findByText(/could not attach this customer/)).toBeTruthy();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});
test('offline registers skip lookup and a fresh scan works after reconnecting',async()=>{
  const f=fixture();f.raw.connectivity.current.value.internetConnected='Disconnected';
  const fetcher=vi.fn();vi.stubGlobal('fetch',fetcher);
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  expect(await screen.findByText(/scanning is unavailable/)).toBeTruthy();
  expect(fetcher).not.toHaveBeenCalled();
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
  f.raw.connectivity.current.value.internetConnected='Connected';
  fetcher.mockImplementation(async()=>reply({customer_id:'101'}));f.scan(CODE);
  expect(await screen.findByText('Customer added to the cart.')).toBeTruthy();
  expect(fetcher).toHaveBeenCalledTimes(2);
});
test('camera opens by itself only when there is no hardware scanner, and closes on exit',()=>{
  const hardware=fixture(['external','camera']);
  render(<MemberScan api={hardware.api}/>);
  expect(hardware.raw.scanner.showCameraScanner).not.toHaveBeenCalled();
  expect(screen.getByText('Use camera')).toBeTruthy();
  cleanup();
  const camera=fixture(['camera']);
  const view=render(<MemberScan api={camera.api}/>);
  expect(camera.raw.scanner.showCameraScanner).toHaveBeenCalledTimes(1);
  view.unmount();
  expect(camera.raw.scanner.hideCameraScanner).toHaveBeenCalled();
  expect(camera.listeners.size).toBe(0);
  expect(camera.changes.size).toBe(0);
  render(<MemberScan api={fixture([]).api}/>);
  expect(screen.getByText(/No scanner is available/)).toBeTruthy();
});

test('switching requires the cart to report the scanned customer',async()=>{
  const f=fixture(); f.raw.cart.current.value.customer={id:100};
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  f.raw.cart.setCustomer.mockResolvedValueOnce(undefined);
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  fireEvent.click(await screen.findByText('Switch to scanned customer'));
  expect(await screen.findByText(/could not attach this customer/,{}, {timeout:4500})).toBeTruthy();
  expect(screen.queryByText('Customer added to the cart.')).toBeNull();
  f.scan(CODE);
  fireEvent.click(await screen.findByText('Switch to scanned customer'));
  expect(await screen.findByText('Customer added to the cart.')).toBeTruthy();
  expect(f.raw.cart.current.value.customer.id).toBe(101);
});

test.each(['revoked','different','aborted'])('anonymous attach checks the card again: %s',async change=>{
  const f=fixture();
  f.raw.session.getSessionToken.mockResolvedValueOnce('first').mockResolvedValueOnce('second');
  let release!:(r:Response)=>void;
  const transport=vi.fn().mockResolvedValueOnce(reply({customer_id:'101'}))
    .mockImplementationOnce(()=>new Promise<Response>(done=>{release=done;}));
  vi.stubGlobal('fetch',transport);
  const view=render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  await waitFor(()=>expect(transport).toHaveBeenCalledTimes(2));
  expect(transport.mock.calls[1][1].headers.Authorization).toBe('Bearer second');
  if(change==='aborted') {
    view.unmount();
    expect(transport.mock.calls[1][1].signal.aborted).toBe(true);
  }
  release(change==='revoked'?reply({},404):reply({customer_id:change==='different'?'102':'101'}));
  if(change!=='aborted')await screen.findByText(/This card is not active|could not attach/);
  await new Promise(r=>setTimeout(r,0));
  expect(f.raw.cart.setCustomer).not.toHaveBeenCalled();
});

test('temporary basket change while attaching suppresses native success',async()=>{
  const f=fixture();
  vi.stubGlobal('fetch',vi.fn(async()=>reply({customer_id:'101'})));
  f.raw.cart.setCustomer.mockImplementationOnce(async customer=>{
    const cart=f.raw.cart.current.value;
    cart.customer=customer;
    for(const quantity of [1,2,1]) {
      cart.lineItems[0].quantity=quantity;
      f.changes.forEach(fn=>fn(cart));
    }
  });
  render(<MemberScan api={f.api}/>);open();f.scan(CODE);
  await screen.findByText(/could not attach/);
  expect(screen.queryByText('Customer added to the cart.')).toBeNull();
});
