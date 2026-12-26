import { retryAfter,retryDelay,safeURL,transient } from './retry.mjs';
import { createResync } from './resync.mjs';
import { handleFrame,ProtocolError } from './events.mjs';

// Native EventSource carries browser cookies. CONNECTING keeps browser recovery;
// CLOSED retires that generation, performs finite HEAD, and creates a NEW source.
export function connectCookieSSE({url,signal,refetch,onEvent=()=>{},onState=()=>{},environment={}}){
 safeURL(url);if(typeof refetch!=='function')throw new TypeError('refetch is required');
 const Source=environment.EventSource??globalThis.EventSource,fetcher=environment.fetch??globalThis.fetch;
 const setTimer=environment.setTimeout??globalThis.setTimeout,clearTimer=environment.clearTimeout??globalThis.clearTimeout,now=environment.now??Date.now,random=environment.random??Math.random;
 const resync=createResync({refetch,onState});let closed=false,source=null,generation=0,timer=null,probe=null,failures=0;
 function clearSource(){generation++;source?.close();source=null;}
 function stop(status='closed'){
  if(closed)return;closed=true;clearSource();if(timer!==null){clearTimer(timer);timer=null;}if(probe){clearTimer(probe.timeout);probe.controller.abort();}resync.close();signal?.removeEventListener('abort',abort);onState({status});
 }
 function schedule(hint=null){if(closed||timer!==null||probe)return;const delay=retryDelay(Math.max(0,failures-1),hint,random);onState({status:'retrying',delay});if(closed)return;timer=setTimer(()=>{timer=null;void check();},delay);}
 async function check(){
  if(closed||probe)return;const current={controller:new AbortController(),timeout:null};probe=current;
  current.timeout=setTimer(()=>current.controller.abort(),5000);let retry=null,again=false,openNext=false;
  try{
   const response=await fetcher(url,{method:'HEAD',credentials:'include',cache:'no-store',redirect:'error',signal:current.controller.signal});
   if(closed||probe!==current)return;
   if(response.status===204)openNext=true;
   else if(response.status===401)stop('login_required');
   else if(response.status===403)stop('access_required');
   else if(transient(response.status)){again=true;retry=retryAfter(response.headers.get('Retry-After'),now());}
   else stop('configuration_error');
  }catch{if(!closed&&probe===current)again=true;}
  finally{
   clearTimer(current.timeout);if(probe===current)probe=null;
   if(!closed){if(openNext)open();else if(again){failures++;schedule(retry);}}
  }
 }
 function recover(){if(closed)return;clearSource();failures++;if(failures===1)void check();else schedule();}
 function open(){
  if(closed)return;if(typeof Source!=='function'){stop('configuration_error');return;}const own=++generation;
  try{source=new Source(url,{withCredentials:true});}catch{failures++;schedule();return;}
  const current=source,valid=()=>!closed&&source===current&&generation===own;
  for(const event of ['broadcast','stream.ready','stream.reset','stream.end'])current.addEventListener(event,message=>{
   if(!valid())return;let frame;
   try{frame={event,data:JSON.parse(message.data)};}catch{stop('protocol_error');return;}
   let action;try{action=handleFrame(frame,{resync,onEvent,onState});}catch(error){stop(error instanceof ProtocolError?'protocol_error':'callback_error');return;}
   if(action==='ready')failures=0;else if(action==='retry')recover();else if(action==='login_required'||action==='access_required')stop(action);
  });
  current.onerror=()=>{if(valid()&&current.readyState===2)recover();};
 }
 const abort=()=>stop();if(signal?.aborted)stop();else{signal?.addEventListener('abort',abort,{once:true});open();}
 return {close:()=>stop()};
}
