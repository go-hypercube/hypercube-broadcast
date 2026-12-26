import test from 'node:test';import assert from 'node:assert/strict';import { connectCookieSSE } from './cookie-sse.mjs';import { fixture,settle } from './test-support.mjs';
const url='https://example.test/broadcast/events?channel=orders.42';
function connect(f,extra={}){return connectCookieSSE({url,refetch:async()=>({current:true}),environment:f.environment,...extra});}
test('CONNECTING keeps native recovery; CLOSED probes once then creates fresh EventSource',async()=>{
 const f=fixture(),client=connect(f);const first=f.sources[0];first.error(0);await settle();assert.equal(f.requests.length,0);assert.equal(f.sources.length,1);first.error(2);first.onerror();await settle();assert.equal(f.requests.length,1);assert.equal(f.requests[0].method,'HEAD');assert.equal(f.requests[0].credentials,'include');assert.equal(f.sources.length,2);assert.equal(f.timers.size,0);client.close();
});
for(const [status,state] of [[401,'login_required'],[403,'access_required'],[404,'configuration_error']])test(`HEAD ${status} stops recovery`,async()=>{
 const f=fixture(),states=[];f.respond(async()=>new Response(null,{status}));const client=connect(f,{onState:value=>states.push(value)});f.sources[0].error(2);await settle();assert.equal(states.at(-1).status,state);assert.equal(f.sources.length,1);assert.equal(f.timers.size,0);client.close();
});
for(const status of [429,503])test(`HEAD ${status} respects Retry-After without duplicate timers/probes`,async()=>{
 const f=fixture();f.respond(async()=>new Response(null,{status,headers:{'Retry-After':'3'}}));const client=connect(f);const first=f.sources[0];first.error(2);first.onerror();await settle();assert.equal(f.requests.length,1);assert.equal(f.timers.size,1);assert.equal([...f.timers.values()][0].delay,3000);f.respond(async()=>new Response(null,{status:204}));await f.fire();assert.equal(f.sources.length,2);client.close();
});
test('ready/reset trigger authoritative refetch; stale callbacks cannot reopen a stopped generation',async()=>{
 const f=fixture(),states=[];let refetches=0;const abort=new AbortController();const client=connect(f,{signal:abort.signal,refetch:async()=>++refetches,onState:value=>states.push(value)});const first=f.sources[0];first.emit('stream.ready',{replay:false});await settle();assert.equal(refetches,1);first.emit('stream.reset',{reason:'backend_unavailable'});await settle();assert.equal(refetches,2);assert.equal(f.sources.length,2);first.onerror();assert.equal(f.sources.length,2);abort.abort();first.emit('stream.ready',{replay:false});first.onerror();await settle();assert.equal(f.timers.size,0);assert.equal(f.sources.filter(source=>source.readyState!==2).length,0);assert.equal(states.at(-1).status,'closed');client.close();
});
test('terminal auth control stops; transient recheck failure probes; invalid JSON is terminal protocol failure',async()=>{
 for(const reason of ['unauthenticated','forbidden','identity_changed','recheck_failed']){const f=fixture(),states=[];const client=connect(f,{onState:value=>states.push(value)});f.sources[0].emit('stream.end',{reason});await settle();assert.equal(f.requests.length,reason==='recheck_failed'?1:0);if(reason!=='recheck_failed')assert.ok(['login_required','access_required'].includes(states.at(-1).status));client.close();}
 const f=fixture(),states=[];const client=connect(f,{onState:value=>states.push(value)});f.sources[0].listeners.get('broadcast')({data:'invalid'});assert.equal(states.at(-1).status,'protocol_error');assert.equal(f.sources[0].readyState,2);client.close();
});
test('stop aborts a pending HEAD probe and refetch; forbidden credential URLs never open',async()=>{
 const f=fixture();let probeSignal;f.respond((_,options)=>new Promise((resolve,reject)=>{probeSignal=options.signal;options.signal.addEventListener('abort',()=>reject(new DOMException('abort','AbortError')));}));const client=connect(f);f.sources[0].error(2);await settle();client.close();assert.equal(probeSignal.aborted,true);await settle();assert.equal(f.sources.length,1);assert.equal(f.timers.size,0);
 assert.throws(()=>connectCookieSSE({url:url+'&token=secret',refetch:async()=>{},environment:f.environment}));
});
test('retry notification may synchronously abort without leaving a timer',async()=>{
 const f=fixture(),stop=new AbortController();f.respond(async()=>new Response(null,{status:503}));const client=connect(f,{signal:stop.signal,onState:state=>{if(state.status==='retrying')stop.abort();}});f.sources[0].error(2);await settle();assert.equal(f.timers.size,0);client.close();
});
