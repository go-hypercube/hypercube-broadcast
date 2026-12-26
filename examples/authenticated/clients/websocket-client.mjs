import {createResync} from './resync.mjs';
import {retryDelay,retryAfter,safeURL} from './retry.mjs';
import {versionProtocol,bytes,channel,action,serverFrame} from './websocket-protocol.mjs';

export class OutcomeUnknown extends Error{constructor(code='outcome_unknown'){super('Request outcome is unknown');this.name='OutcomeUnknown';this.outcome='unknown';this.code=code;}}
export class RequestRejected extends Error{constructor(code='request_rejected'){super('Request was rejected');this.name='RequestRejected';this.outcome='rejected';this.code=code;}}
function limitsFrom(input={}){const l={maxEventBytes:65536,maxMessageBytes:65536,maxResultBytes:65536,maxChannels:32,maxPending:32,maxBufferedBytes:1048576,requestTimeout:30000,handshakeTimeout:10000,...input};for(const value of Object.values(l))if(!Number.isSafeInteger(value)||value<=0)throw new Error('invalid client limits');if(l.maxPending>32||l.maxChannels>(Number.MAX_SAFE_INTEGER-256)/203)throw new Error('invalid client limits');l.controlBytes=Math.max(8192,256+203*l.maxChannels);l.frameBytes=Math.max(l.controlBytes,l.maxEventBytes+64,l.maxResultBytes);return l;}
function socketURL(value){const url=new URL(value,globalThis.location?.href??'http://localhost/');if(url.protocol==='http:')url.protocol='ws:';if(url.protocol==='https:')url.protocol='wss:';if(!['ws:','wss:'].includes(url.protocol))throw new Error('invalid websocket URL');safeURL(url.href.replace(/^ws:/,'http:').replace(/^wss:/,'https:'));return url;}
function list(value,max){if(!Array.isArray(value)||value.length===0||value.length>max||!value.every(channel))throw new RequestRejected('invalid_channels');return [...new Set(value)].sort();}

// Native browser buffers cannot be bounded by this library. Server limits,
// promptly returning callbacks, bounded pending work and bufferedAmount checks
// bound what this wrapper controls. Sent actions are never replayed.
export function connectWebSocket(options){
 const env={WebSocket:globalThis.WebSocket,setTimeout:globalThis.setTimeout.bind(globalThis),clearTimeout:globalThis.clearTimeout.bind(globalThis),now:Date.now,random:Math.random,...options.environment};
 const limits=limitsFrom(options.limits),base=socketURL(options.url),pending=new Map(),waiters=new Set();
 let desired=[...new Set(base.searchParams.getAll('channel'))].sort();if(desired.length>limits.maxChannels||!desired.every(channel))throw new Error('invalid initial channels');
 let acknowledged=[],current=null,operation=null,generation=0,closed=false,serializing=false,attempt=0,retryTimer=null,retryHint=null;
 async function operationCall(controller,fn){const timer=env.setTimeout(()=>controller.abort(),limits.handshakeTimeout);try{return await fn();}finally{env.clearTimeout(timer);}}
 const notify=state=>{try{options.onState?.(state);}catch{}};
 const resync=createResync({refetch:options.refetch??(async()=>undefined),onState:state=>{if((state.status==='snapshot'||state.status==='refetch_failed')&&(!current?.active||!current.ready))return;notify(state);}});
 function recomputeDesired(){const next=new Set(acknowledged);for(const p of pending.values()){if(p.kind==='subscribe')for(const ch of p.channels)next.add(ch);if(p.kind==='unsubscribe')for(const ch of p.channels)next.delete(ch);}desired=[...next].sort();}
 function clearPending(){for(const p of pending.values()){env.clearTimeout(p.timer);p.reject(new OutcomeUnknown());}pending.clear();}
 function finish(reason='closed'){
  if(closed)return;closed=true;acknowledged=[];generation++;operation?.abort();operation=null;if(retryTimer!==null)env.clearTimeout(retryTimer);retryTimer=null;resync.close();clearPending();
  for(const waiter of waiters)waiter.reject(new RequestRejected(reason));waiters.clear();if(current){current.active=false;env.clearTimeout(current.handshake);try{current.socket.close(1000,'client_closed');}catch{}current=null;}
  options.signal?.removeEventListener('abort',abort);notify({status:reason});
 }
 function drop(session){if(!session.active)return;session.active=false;session.ready=false;acknowledged=[];env.clearTimeout(session.handshake);clearPending();notify({status:'offline'});}
 function closeSession(session){if(session!==current)return;drop(session);try{session.socket.close(1000,'refetch_required');}catch{void disconnected(session,1006);}}
 async function disconnected(session,code){
  if(session!==current||closed)return;drop(session);if(closed||session!==current)return;current=null;operation?.abort();const controller=new AbortController();operation=controller;
  if(code===4401||code===4403){finish(code===4403?'access_required':'login_required');return;}
  try{
   const response=await operationCall(controller,()=>options.probe?.({signal:controller.signal,channels:[...desired]})??Promise.resolve({status:204,headers:new Headers()}));if(closed||operation!==controller)return;
   if(response.status===401||response.status===403){finish(response.status===403?'access_required':'login_required');return;}
   if(response.status!==204&&response.status!==200&&response.status!==429&&response.status<500){finish('protocol_error');return;}
   const hint=retryAfter(response.headers?.get?.('Retry-After'),env.now());if(hint!==null)retryHint=hint;
  }catch{if(operation!==controller||closed)return;}
  if(closed||operation!==controller)return;operation=null;const delay=retryDelay(attempt++,retryHint,env.random);retryTimer=env.setTimeout(()=>{retryTimer=null;void connect();},delay);
 }
 function protocolFailure(){finish('protocol_error');}
 function message(session,raw){
  if(closed||session!==current||!session.active)return;
  try{
   const v=serverFrame(raw,limits);
   if(!session.ready){if(v.type!=='stream.ready')throw new Error('ready must be first');if(JSON.stringify(v.channels)!==JSON.stringify(session.channels))throw new Error('unexpected initial membership');session.ready=true;acknowledged=[...v.channels];env.clearTimeout(session.handshake);attempt=0;retryHint=v.retryMs;notify({status:'connected'});resync.request();for(const waiter of waiters)waiter.resolve();waiters.clear();return;}
   switch(v.type){
   case 'stream.ready':throw new Error('duplicate readiness');
   case 'broadcast':resync.request();options.onEvent?.(v.event);return;
   case 'stream.reset':drop(session);if(closed||current!==session)return;notify({status:'reset',reason:v.reason});resync.request();closeSession(session);return;
   case 'stream.end':if(['unauthenticated','identity_changed','forbidden'].includes(v.reason)){finish(v.reason==='forbidden'?'access_required':'login_required');}else closeSession(session);return;
   default:{
    const p=pending.get(v.id);if(!p||p.generation!==session.generation)throw new Error('unexpected correlation');
    if(v.type!=='error'&&v.type!==({request:'result',subscribe:'subscribed',unsubscribe:'unsubscribed'}[p.kind]))throw new Error('mismatched reply');
    if(v.type==='subscribed'||v.type==='unsubscribed'){
     const expected=new Set(acknowledged);for(const ch of p.channels)if(p.kind==='subscribe')expected.add(ch);else expected.delete(ch);
     if(JSON.stringify([...expected].sort())!==JSON.stringify(v.channels))throw new Error('unexpected membership');acknowledged=[...v.channels];
    }
    env.clearTimeout(p.timer);pending.delete(v.id);
    if(v.type==='error'){
     if(p.kind!=='request'&&v.error.outcome==='rejected')recomputeDesired();
     if(v.error.outcome==='unknown'){p.reject(new OutcomeUnknown(v.error.code));resync.request();if(p.kind!=='request')closeSession(session);}else p.reject(new RequestRejected(v.error.code));
    }else{if(p.kind!=='request')recomputeDesired();p.resolve(p.kind==='request'?v.data:[...acknowledged]);}
   }
   }
  }catch{protocolFailure();}
 }
 async function connect(){
  if(closed||current||operation)return;const controller=new AbortController();operation=controller;const id=++generation;const channels=[...desired];
  notify({status:'connecting'});
  if(closed||controller.signal.aborted)return;
  try{
   const protocols=await operationCall(controller,()=>options.getProtocols?.({signal:controller.signal,channels})??Promise.resolve([versionProtocol]));if(closed||operation!==controller||id!==generation)return;
   if(!Array.isArray(protocols)||!protocols.includes(versionProtocol))throw new Error('invalid protocols');
   const target=new URL(base);target.searchParams.delete('channel');for(const ch of channels)target.searchParams.append('channel',ch);
   const socket=new env.WebSocket(target.href,protocols),session={socket,generation:id,active:true,ready:false,channels,next:1,handshake:null};current=session;operation=null;
   session.handshake=env.setTimeout(()=>closeSession(session),limits.handshakeTimeout);
   socket.onopen=()=>{if(session===current&&session.active&&socket.protocol!==versionProtocol)protocolFailure();};
   socket.onmessage=event=>message(session,event.data);
   socket.onerror=()=>{};socket.onclose=event=>{void disconnected(session,event.code);};
  }catch(error){
   if(closed||operation!==controller)return;operation=null;
   if(error?.retryAfter)retryHint=retryAfter(error.retryAfter,env.now());
   if(error?.status===401||error?.status===403){finish(error.status===403?'access_required':'login_required');return;}
   const session={active:true,ready:false,generation:id,socket:{close(){}},handshake:null};current=session;void disconnected(session,1006);
  }
 }
 function command(kind,body){
  return new Promise((resolve,reject)=>{
   const session=current;if(closed||!session?.active||!session.ready||session.socket.readyState!==1){reject(new RequestRejected('offline'));return;}
   if(serializing){reject(new RequestRejected('reentrant_command'));return;}
   if(kind==='subscribe'&&new Set([...desired,...body.channels]).size>limits.maxChannels){reject(new RequestRejected('capacity'));return;}
   if(pending.size>=limits.maxPending){reject(new RequestRejected('capacity'));return;}
   const id=String(session.next);if(!Number.isSafeInteger(session.next)||session.next>9007199254740991){reject(new RequestRejected('sequence_exhausted'));return;}
   // Application toJSON callbacks must not reuse this command's ID or pending slot.
   let raw;serializing=true;try{raw=JSON.stringify({type:kind,id,...body});const size=bytes(raw);if(size>limits.maxMessageBytes||session.socket.bufferedAmount+size>limits.maxBufferedBytes)throw new Error('capacity');if(kind==='request'&&!Object.hasOwn(JSON.parse(raw),'data')){reject(new RequestRejected('invalid_request'));return;}}catch{reject(new RequestRejected('capacity'));return;}finally{serializing=false;}
   if(closed||current!==session||!session.active||!session.ready||session.socket.readyState!==1){reject(new RequestRejected('offline'));return;}
   if(pending.size>=limits.maxPending){reject(new RequestRejected('capacity'));return;}
   const record={resolve,reject,generation:session.generation,kind,channels:body.channels,timer:null};pending.set(id,record);
   try{session.socket.send(raw);}catch{pending.delete(id);reject(new RequestRejected('send_failed'));closeSession(session);return;}
   session.next++;if(kind!=='request')recomputeDesired();
   record.timer=env.setTimeout(()=>{if(!pending.has(id))return;resync.request();closeSession(session);},limits.requestTimeout);
  });
 }
 function abort(){finish('closed');}
 options.signal?.addEventListener('abort',abort,{once:true});if(options.signal?.aborted)finish();else void connect();
 return {
  ready(){if(closed)return Promise.reject(new RequestRejected('closed'));if(current?.active&&current.ready)return Promise.resolve();if(waiters.size>=32)return Promise.reject(new RequestRejected('capacity'));return new Promise((resolve,reject)=>waiters.add({resolve,reject}));},
  request(name,data){if(!action(name)||data===undefined)return Promise.reject(new RequestRejected('invalid_request'));return command('request',{action:name,data});},
  subscribe(values){try{return command('subscribe',{channels:list(values,limits.maxChannels)});}catch(error){return Promise.reject(error);}},
  unsubscribe(values){try{return command('unsubscribe',{channels:list(values,limits.maxChannels)});}catch(error){return Promise.reject(error);}},
  channels(){return [...acknowledged];},close(){finish();}
 };
}
