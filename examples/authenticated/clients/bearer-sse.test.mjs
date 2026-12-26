import test from 'node:test';import assert from 'node:assert/strict';import { connectBearerSSE } from './bearer-sse.mjs';import { fixture,settle,stream } from './test-support.mjs';
const url='https://example.test/broadcast/events?channel=orders.42';
function connect(f,extra={}){return connectBearerSSE({url,getToken:async()=>'private-token',refetch:async()=>({current:true}),environment:f.environment,...extra});}
test('bearer uses Authorization only, handles ready/broadcast, and cancels a blocked body read',async()=>{
 const f=fixture(),body=stream(),events=[],states=[];f.respond(async()=>body.response);const client=connect(f,{onEvent:value=>events.push(value),onState:value=>states.push(value)});await settle();assert.equal(f.requests[0].headers.Authorization,'Bearer private-token');assert.equal(f.requests[0].url.includes('private-token'),false);assert.equal(f.requests[0].headers['Last-Event-ID'],undefined);body.send('retry: 3000\n\nevent: stream.ready\ndata: {"replay":false}\n\nevent: broadcast\nid: one\ndata: {"id":"one","channel":"orders.42","data":{"changed":true}}\n\n');await settle();assert.equal(events.length,1);assert.ok(states.some(state=>state.status==='snapshot'));await client.close();await settle();assert.equal(body.canceled,1);assert.equal(f.timers.size,0);
});
for(const [status,state] of [[401,'login_required'],[403,'access_required'],[404,'configuration_error']])test(`bearer status ${status} stops before body parsing`,async()=>{
 const f=fixture(),states=[];f.respond(async()=>new Response('not a stream',{status}));const client=connect(f,{onState:value=>states.push(value)});await settle();assert.equal(states.at(-1).status,state);assert.equal(f.timers.size,0);await client.close();
});
test('503/429 and network failure use one cancelable retry timer with Retry-After',async()=>{
 for(const status of [503,429]){const f=fixture();f.respond(async()=>new Response(null,{status,headers:{'Retry-After':new Date(f.environment.now()+4000).toUTCString()}}));const client=connect(f);await settle();assert.equal(f.timers.size,1);assert.equal([...f.timers.values()][0].delay,4000);await client.close();assert.equal(f.timers.size,0);}
 const f=fixture();f.respond(async()=>{throw new TypeError('network failure')});const client=connect(f);await settle();assert.equal(f.timers.size,1);await client.close();assert.equal(f.timers.size,0);
});
test('invalid content type, JSON, UTF-8 and oversized frame report protocol failure',async()=>{
 for(const bad of ['type','json','utf8','size']){const f=fixture(),states=[];let body;if(bad==='type'){f.respond(async()=>new Response('html',{headers:{'Content-Type':'text/html'}}));}else{body=stream();f.respond(async()=>body.response);}const client=connect(f,{onState:value=>states.push(value),maxEventBytes:32});await settle();if(body){if(bad==='json')body.send('data: invalid\n\n');else if(bad==='size')body.send('data: "'+'x'.repeat(600)+'"\n\n');else body.sendBytes(Uint8Array.of(0xff,10));}await settle();assert.equal(states.at(-1).status,'protocol_error');assert.equal(f.timers.size,0);await client.close();}
});
test('reset cancels old attempt before reconnect; auth end never reconnects',async()=>{
 const f=fixture(),first=stream(),second=stream();let request=0;f.respond(async()=>++request===1?first.response:second.response);const client=connect(f);await settle();first.send('event: stream.reset\ndata: {"reason":"backend_unavailable"}\n\n');await settle();assert.equal(first.canceled,1);assert.equal(f.timers.size,1);await f.fire();assert.equal(f.requests.length,2);second.send('event: stream.end\ndata: {"reason":"identity_changed"}\n\n');await settle();assert.equal(f.timers.size,0);assert.equal(second.canceled,1);await client.close();
});
test('stop aborts outstanding token retrieval and never starts a stale fetch',async()=>{
 const f=fixture();let signal,resolve;const client=connect(f,{getToken:options=>{signal=options.signal;return new Promise(done=>{resolve=done})}});await settle();const closed=client.close();assert.equal(signal.aborted,true);resolve('late-token');await closed;await settle();assert.equal(f.requests.length,0);assert.equal(f.timers.size,0);
});
test('network read failure preserves the latest bounded server retry hint',async()=>{
 const f=fixture();let controller;const body=new ReadableStream({start(value){controller=value;}});f.respond(async()=>new Response(body,{headers:{'Content-Type':'text/event-stream'}}));const client=connect(f);await settle();controller.enqueue(new TextEncoder().encode('retry: 20000\n\n'));await settle();controller.error(new TypeError('network drop'));await settle();assert.equal([...f.timers.values()][0]?.delay,20000);await client.close();
});
test('retry notification may synchronously abort without leaving a timer',async()=>{
 const f=fixture(),stop=new AbortController();f.respond(async()=>new Response(null,{status:503}));const client=connect(f,{signal:stop.signal,onState:state=>{if(state.status==='retrying')stop.abort();}});await settle();assert.equal(f.timers.size,0);await client.close();
});
