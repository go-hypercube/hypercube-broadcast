import test from 'node:test';
import assert from 'node:assert/strict';
import {connectWebSocket,OutcomeUnknown,RequestRejected} from './websocket-client.mjs';
import {settle} from './test-support.mjs';
function fixture(){
 const sockets=[],timers=new Map();let counter=0,clock=0,probes=0,protocolCalls=0,status=204;
 class WebSocket{
  constructor(url,protocols){this.url=url;this.protocols=protocols;this.protocol='hypercube.broadcast.v1';this.readyState=0;this.bufferedAmount=0;this.sent=[];sockets.push(this);assert.ok(sockets.filter(s=>s.readyState!==3).length<=1,'parallel sockets');}
  send(raw){if(this.readyState===2||this.readyState===3)return;assert.equal(this.readyState,1);this.sent.push(JSON.parse(raw));}
  close(code=1000){if(this.readyState===3)return;this.readyState=3;queueMicrotask(()=>this.onclose?.({code}));}
  open(){this.readyState=1;this.onopen?.();}
  message(value){this.onmessage?.({data:typeof value==='string'||value instanceof Uint8Array?value:JSON.stringify(value)});}
 }
 const environment={WebSocket,now:()=>clock,random:()=>0,setTimeout(fn,delay){const id=++counter;timers.set(id,{fn,delay});return id;},clearTimeout(id){timers.delete(id);}};
 const options={url:'ws://example.test/broadcast/ws?channel=room.7',environment,getProtocols:async()=>{protocolCalls++;return ['hypercube.broadcast.v1'];},probe:async()=>{probes++;return new Response(null,{status,headers:status===503?{'Retry-After':'1'}:{}});}};
 return {sockets,timers,options,get probes(){return probes;},get protocolCalls(){return protocolCalls;},status(value){status=value;},async fireWhere(predicate){const entry=[...timers].find(([,value])=>predicate(value.delay));assert.ok(entry,'missing timer');timers.delete(entry[0]);clock+=entry[1].delay;entry[1].fn();await settle();}};
}
async function started(f,extra={}){const states=[];const client=connectWebSocket({...f.options,...extra,onState:s=>{states.push(s);extra.onState?.(s);}});await settle();const socket=f.sockets.at(-1);socket.open();socket.message({type:'stream.ready',version:1,replay:false,retryMs:250,channels:['room.7']});await client.ready();return {client,socket,states};}

test('request IDs, correlation and null results',async()=>{const f=fixture(),{client,socket}=await started(f);const result=client.request('chat.send',{text:'Hi'});assert.equal(socket.sent[0].id,'1');socket.message({type:'result',id:'1',data:null});assert.equal(await result,null);client.close();assert.equal(f.timers.size,0);});
test('offline and before-ready sends are rejected without queuing',async()=>{const f=fixture();const client=connectWebSocket(f.options);await assert.rejects(client.request('a',null),RequestRejected);await settle();assert.equal(f.sockets[0].sent.length,0);client.close();});
test('pending map, message bytes and bufferedAmount bounds',async()=>{const f=fixture(),{client,socket}=await started(f);socket.bufferedAmount=1048576;await assert.rejects(client.request('a',null),RequestRejected);socket.bufferedAmount=0;await assert.rejects(client.request('a','x'.repeat(65536)),RequestRejected);const requests=[];for(let i=0;i<32;i++)requests.push(client.request('a',null).catch(e=>e));await assert.rejects(client.request('a',null),RequestRejected);assert.equal(socket.sent.length,32);client.close();for(const result of await Promise.all(requests))assert.ok(result instanceof OutcomeUnknown);assert.equal(f.timers.size,0);});
test('disconnect reports sent work unknown and never resends',async()=>{const f=fixture(),{client,socket}=await started(f);const pending=client.request('a',null);socket.close(1006);await assert.rejects(pending,OutcomeUnknown);await settle();await f.fireWhere(delay=>delay<10000);const next=f.sockets.at(-1);next.open();next.message({type:'stream.ready',version:1,replay:false,retryMs:250,channels:['room.7']});await client.ready();assert.equal(next.sent.length,0);assert.equal(f.protocolCalls,2);client.close();});
test('sent timeout closes connection and invalidates late replies',async()=>{const f=fixture(),{client,socket}=await started(f,{limits:{requestTimeout:20}});const pending=client.request('a',null);const rejected=assert.rejects(pending,OutcomeUnknown);await f.fireWhere(delay=>delay===20);await rejected;socket.message({type:'result',id:'1',data:'late'});assert.equal(socket.readyState,3);client.close();});
test('subscription state changes only after ACK; unknown changes reconcile desired state',async()=>{const f=fixture(),{client,socket}=await started(f);const change=client.subscribe(['room.8']);assert.deepEqual(client.channels(),['room.7']);socket.message({type:'subscribed',id:'1',channels:['room.7','room.8']});assert.deepEqual(await change,['room.7','room.8']);const removed=client.unsubscribe(['room.7']);socket.close(1006);await assert.rejects(removed,OutcomeUnknown);await settle();await f.fireWhere(delay=>delay<10000);assert.equal(new URL(f.sockets.at(-1).url).searchParams.getAll('channel').join(','),'room.8');client.close();});
test('old generation replies cannot settle new request IDs',async()=>{const f=fixture(),{client,socket}=await started(f);socket.close(1006);await settle();await f.fireWhere(delay=>delay<10000);const next=f.sockets.at(-1);next.open();next.message({type:'stream.ready',version:1,replay:false,retryMs:250,channels:['room.7']});await client.ready();const pending=client.request('a',null);let settled=false;pending.then(()=>{settled=true});socket.message({type:'result',id:'1',data:'old'});await settle();assert.equal(settled,false);next.message({type:'result',id:'1',data:'new'});assert.equal(await pending,'new');client.close();});
test('server unknown error stays unknown, safe rejection stays rejected',async()=>{const f=fixture(),{client,socket}=await started(f);for(const [id,outcome,Type] of [['1','unknown',OutcomeUnknown],['2','rejected',RequestRejected]]){const pending=client.request('a',null);socket.message({type:'error',id,error:{code:'request_failed',message:'Request failed',outcome}});await assert.rejects(pending,Type)}client.close();});
test('malformed, binary, oversized and wrong-subprotocol responses stop safely',async()=>{for(const bad of ['{',new Uint8Array(3),'x'.repeat(70000),JSON.stringify({type:'result',id:'1',data:null,forged:true})]){const f=fixture(),{client,socket}=await started(f);socket.message(bad);await settle();assert.equal(socket.readyState,3);client.close()}const f=fixture();const client=connectWebSocket(f.options);await settle();f.sockets[0].protocol='other';f.sockets[0].open();await settle();assert.equal(f.sockets[0].readyState,3);client.close();});
test('HEAD 401/403 and private auth close codes stop recovery',async()=>{for(const status of [401,403]){const f=fixture(),{client,socket}=await started(f);f.status(status);socket.close(1006);await settle();assert.equal(f.timers.size,0);client.close()}for(const code of [4401,4403]){const f=fixture(),{client,socket}=await started(f);socket.close(code);await settle();assert.equal(f.probes,0);assert.equal(f.timers.size,0);client.close()}});
test('Retry-After, fresh protocols and abort keep one recovery operation',async()=>{const f=fixture();const controller=new AbortController();const {client,socket}=await started(f,{signal:controller.signal});f.status(503);socket.close(1006);await settle();assert.ok([...f.timers.values()].some(t=>t.delay>=1000));controller.abort();assert.equal(f.timers.size,0);client.close();});
test('ready/reset invalidations coalesce authoritative refetches',async()=>{const f=fixture();let calls=0;const {client,socket}=await started(f,{refetch:async()=>{calls++;return {revision:calls}}});await settle();socket.message({type:'stream.reset',reason:'backend_unavailable'});await settle();assert.ok(calls>=2);client.close();});

test('duplicate fields, malformed IDs and membership fail closed',async()=>{for(const bad of ['{"type":"result","type":"result","id":"1","data":null}',JSON.stringify({type:'result',id:'01',data:null}),JSON.stringify({type:'subscribed',id:'1',channels:['room.8','room.7']})]){const f=fixture(),{client,socket}=await started(f);const result=client.request('a',null).catch(e=>e);socket.message(bad);assert.ok(await result instanceof OutcomeUnknown);assert.equal(socket.readyState,3);client.close();}});
test('local membership bound rejects before consuming an ID',async()=>{const f=fixture(),{client,socket}=await started(f,{limits:{maxChannels:1}});await assert.rejects(client.subscribe(['room.8']),RequestRejected);const result=client.request('a',null);assert.equal(socket.sent[0].id,'1');socket.message({type:'result',id:'1',data:null});await result;client.close();});

test('valid opaque application payloads retain server JSON compatibility',async()=>{
 let event;const f=fixture(),{client,socket}=await started(f,{onEvent:value=>{event=value;}});
 socket.message('{"type":"broadcast","event":{"id":"event-1","channel":"room.7","name":"changed","time":"2026-12-26T00:00:00Z","data":{"value":1,"value":2}}}');
 assert.equal(event?.data.value,2);assert.equal(socket.readyState,1);
 socket.message('{"type":"broadcast","event":{"id":"event-2","channel":"room.7","name":"changed","time":"2026-12-26T00:00:00Z","data":'+'['.repeat(6000)+'null'+']'.repeat(6000)+'}}');assert.equal(socket.readyState,1);
 const duplicate=client.request('a',null);socket.message('{"type":"result","id":"1","data":{"value":1,"value":2}}');assert.deepEqual(await duplicate,{value:2});
 const deep=client.request('a',null);socket.message('{"type":"result","id":"2","data":'+'['.repeat(200)+'null'+']'.repeat(200)+'}');let value=await deep;for(let i=0;i<200;i++)value=value[0];assert.equal(value,null);assert.equal(socket.readyState,1);client.close();
});
test('non-JSON request data is rejected before send without invalidating other work',{timeout:2000},async t=>{
 const f=fixture(),{client,socket}=await started(f);t.after(()=>client.close());const first=client.request('a',null).catch(error=>error);
 for(const value of [()=>{},Symbol('not JSON'),{toJSON(){return undefined;}}]){const count=socket.sent.length;const result=client.request('a',value);if(socket.sent.length>count)socket.message({type:'error',id:socket.sent.at(-1).id,error:{code:'request_failed',message:'Unknown',outcome:'unknown'}});await assert.rejects(result,RequestRejected);}
 assert.equal(socket.sent.length,1);assert.equal(socket.readyState,1);socket.message({type:'result',id:'1',data:'first'});assert.equal(await first,'first');
 const second=client.request('a',null);assert.equal(socket.sent[1].id,'2');socket.message({type:'result',id:'2',data:'second'});assert.equal(await second,'second');client.close();
});

test('reentrant stop during serialization cannot enqueue work on a closed socket',{timeout:2000},async()=>{
 const f=fixture(),{client,socket}=await started(f);
 const result=client.request('a',{toJSON(){client.close();return null;}}).catch(error=>error);
 assert.equal(socket.sent.length,0);assert.equal(f.timers.size,0);
 assert.ok(await result instanceof RequestRejected);
});

test('closed, aborted and terminal sessions clear acknowledged channels',async t=>{
 for(const reason of ['close','abort','auth_close','auth_end','protocol_error'])await t.test(reason,async t=>{
  const f=fixture(),controller=new AbortController(),observed=[];let client;
  const active=await started(f,{signal:controller.signal,onState:state=>{if(client)observed.push({status:state.status,channels:client.channels()});}});
  client=active.client;t.after(()=>client.close());assert.deepEqual(client.channels(),['room.7']);
  switch(reason){
   case 'close':client.close();break;
   case 'abort':controller.abort();break;
   case 'auth_close':active.socket.close(4401);await settle();break;
   case 'auth_end':active.socket.message({type:'stream.end',reason:'forbidden'});break;
   case 'protocol_error':active.socket.message('{');break;
  }
  assert.deepEqual(client.channels(),[]);
  assert.ok(observed.length>0);for(const state of observed)assert.deepEqual(state.channels,[],state.status);
  assert.equal(f.timers.size,0);
 });
});
test('disconnect clears current membership but preserves unknown desired changes for fresh readiness',async t=>{
 const f=fixture(),observed=[];let client;
 const active=await started(f,{onState:state=>{if(client&&state.status==='offline')observed.push(client.channels());}});client=active.client;t.after(()=>client.close());
 const change=client.subscribe(['room.8']);assert.deepEqual(client.channels(),['room.7']);
 active.socket.close(1006);await assert.rejects(change,OutcomeUnknown);await settle();
 assert.deepEqual(client.channels(),[]);assert.deepEqual(observed,[[]]);
 active.socket.message({type:'subscribed',id:'1',channels:['room.7','room.8']});assert.deepEqual(client.channels(),[]);
 await f.fireWhere(delay=>delay<10000);const next=f.sockets.at(-1);
 assert.deepEqual(new URL(next.url).searchParams.getAll('channel'),['room.7','room.8']);assert.deepEqual(client.channels(),[]);
 next.open();assert.deepEqual(client.channels(),[]);
 next.message({type:'stream.ready',version:1,replay:false,retryMs:250,channels:['room.7','room.8']});await client.ready();
 assert.deepEqual(client.channels(),['room.7','room.8']);assert.equal(next.sent.length,0);
});
test('reset invalidates membership before notifying application callbacks',async t=>{
 const f=fixture(),observed=[];let client;
 const active=await started(f,{onState:state=>{if(client)observed.push({status:state.status,channels:client.channels()});}});client=active.client;t.after(()=>client.close());
 active.socket.message({type:'stream.reset',reason:'backend_unavailable'});
 assert.deepEqual(client.channels(),[]);
 assert.ok(observed.some(state=>state.status==='reset'));for(const state of observed)assert.deepEqual(state.channels,[],state.status);
 await settle();await f.fireWhere(delay=>delay<10000);const next=f.sockets.at(-1);
 assert.deepEqual(new URL(next.url).searchParams.getAll('channel'),['room.7']);assert.deepEqual(client.channels(),[]);
});
test('request timeout clears membership before the socket close event',async t=>{
 const f=fixture(),{client}=await started(f,{limits:{requestTimeout:20}});t.after(()=>client.close());
 const unknown=assert.rejects(client.request('a',null),OutcomeUnknown);await f.fireWhere(delay=>delay===20);await unknown;
 assert.deepEqual(client.channels(),[]);
});

test('closing from the offline callback starts no recovery work',async t=>{
 const f=fixture(),signals=[];let client;
 const active=await started(f,{onState:state=>{if(state.status==='offline')client.close();},probe:({signal})=>{signals.push(signal);return new Promise(resolve=>signal.addEventListener('abort',()=>resolve({status:204}),{once:true}));}});
 client=active.client;t.after(()=>client.close());
 active.socket.close(1006);await settle();
 assert.equal(signals.length,0,'recovery must not start after close');
 assert.equal(f.timers.size,0);assert.equal(f.sockets.length,1);
 await assert.rejects(client.ready(),RequestRejected);
});
test('serialization rejects reentrant commands without losing correlation or capacity',async t=>{
 for(const kind of ['request','subscribe','unsubscribe'])await t.test(kind,async t=>{
  const f=fixture(),{client,socket}=await started(f,{limits:{maxPending:1}});t.after(()=>client.close());let nested;
  const outer=client.request('a',{toJSON(){nested=(kind==='request'?client.request('a',null):client[kind](['room.7'])).catch(error=>error);return {value:1};}}).catch(error=>error);
  assert.deepEqual(socket.sent.map(frame=>frame.id),['1']);
  assert.deepEqual(socket.sent[0].data,{value:1});
  assert.ok(await nested instanceof RequestRejected);
  await assert.rejects(client.request('a',null),RequestRejected);
  socket.message({type:'result',id:'1',data:'outer'});assert.equal(await outer,'outer');
  const next=client.request('a',null).catch(error=>error);assert.equal(socket.sent[1].id,'2');
  client.close();assert.ok(await next instanceof OutcomeUnknown);assert.equal(f.timers.size,0);
 });
});
