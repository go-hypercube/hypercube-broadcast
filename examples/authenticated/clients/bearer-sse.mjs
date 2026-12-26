import { retryAfter,retryDelay,clampRetry,safeURL,transient } from './retry.mjs';
import { createResync } from './resync.mjs';
import { createSSEParser } from './sse-parser.mjs';
import { handleFrame,ProtocolError } from './events.mjs';

class RetryAttempt extends Error{}
// A single cancelable streaming fetch attempt; IDs never become replay headers.
// close() returns the current attempt's join promise when application callbacks
// honor cancellation. It never starts token refresh or repeats application work.
export function connectBearerSSE({url,getToken,signal,refetch,onEvent=()=>{},onState=()=>{},maxEventBytes=65536,environment={}}){
 safeURL(url);if(typeof getToken!=='function'||typeof refetch!=='function')throw new TypeError('getToken and refetch are required');
 const fetcher=environment.fetch??globalThis.fetch,setTimer=environment.setTimeout??globalThis.setTimeout,clearTimer=environment.clearTimeout??globalThis.clearTimeout,now=environment.now??Date.now,random=environment.random??Math.random;
 const resync=createResync({refetch,onState});let closed=false,active=null,timer=null,failures=0;
 function cancelReader(attempt){if(attempt?.reader&&!attempt.canceling)attempt.canceling=attempt.reader.cancel().catch(()=>{});}
 function stop(status='closed'){
  if(!closed){closed=true;if(timer!==null){clearTimer(timer);timer=null;}if(active){if(active.timeout!==null)clearTimer(active.timeout);active.controller.abort();cancelReader(active);}resync.close();signal?.removeEventListener('abort',abort);onState({status});}
  return active?.done??Promise.resolve();
 }
 function schedule(hint){if(closed||timer!==null)return;const delay=retryDelay(failures++,hint,random);onState({status:'retrying',delay});if(closed)return;timer=setTimer(()=>{timer=null;start();},delay);}
 async function attempt(own){
  let again=false,hint=null,tokenPhase=true,retryHint=null;
  try{
   if(closed)return;own.timeout=setTimer(()=>own.controller.abort(),5000);
   const token=await getToken({signal:own.controller.signal});tokenPhase=false;if(closed)return;if(own.controller.signal.aborted)throw new RetryAttempt();
   if(typeof token!=='string'||!token||/[\r\n]/.test(token)){stop('login_required');return;}
   own.response=await fetcher(url,{method:'GET',headers:{Authorization:`Bearer ${token}`},credentials:'omit',cache:'no-store',redirect:'error',signal:own.controller.signal});
   clearTimer(own.timeout);own.timeout=null;if(closed)return;
   const response=own.response;
   if(response.status===401){stop('login_required');return;}if(response.status===403){stop('access_required');return;}
   if(transient(response.status)){again=true;hint=retryAfter(response.headers.get('Retry-After'),now());return;}
   if(response.status!==200){stop('configuration_error');return;}
   if(response.headers.get('Content-Type')?.split(';',1)[0].trim().toLowerCase()!=='text/event-stream'||!response.body)throw new ProtocolError('invalid stream response');
   own.reader=response.body.getReader();
   const parser=createSSEParser({maxEventBytes,onFrame:frame=>{
    if(closed)throw new RetryAttempt();if(frame.retry!==undefined)retryHint=clampRetry(frame.retry);if(frame.data===undefined)return;
    const action=handleFrame(frame,{resync,onEvent,onState});if(action==='ready')failures=0;
    else if(action==='retry'){hint=retryHint;throw new RetryAttempt();}else if(action==='login_required'||action==='access_required'){stop(action);throw new RetryAttempt();}
   }});
   while(!closed){const part=await own.reader.read();if(closed)break;if(part.done){try{parser.finish();}catch(error){if(error instanceof RetryAttempt)throw error;throw new ProtocolError('invalid final frame');}hint=retryHint;again=true;break;}try{parser.feed(part.value);}catch(error){if(error instanceof RetryAttempt||error instanceof ProtocolError)throw error;throw new ProtocolError('invalid SSE frame');}}
  }catch(error){
   if(!closed){if(error instanceof ProtocolError)stop('protocol_error');else if(tokenPhase&&!own.controller.signal.aborted)stop('token_error');else {hint=retryHint;again=true;}}
  }finally{
   if(own.timeout!==null)clearTimer(own.timeout);own.controller.abort();
   try{if(own.reader){cancelReader(own);await own.canceling;}else if(own.response?.body){await own.response.body.cancel();}}catch{}finally{own.reader?.releaseLock();}
   if(active===own)active=null;if(again&&!closed)schedule(hint);
  }
 }
 function start(){if(closed||active)return;const own={controller:new AbortController(),reader:null,response:null,canceling:null,timeout:null,done:null};active=own;own.done=Promise.resolve().then(()=>attempt(own));}
 const abort=()=>{void stop();};if(signal?.aborted)void stop();else{signal?.addEventListener('abort',abort,{once:true});start();}
 return {close:()=>stop()};
}
