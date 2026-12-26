import {connectCookieWebSocket} from '/clients/cookie-websocket.mjs';
import {connectBearerWebSocket} from '/clients/bearer-websocket.mjs';
import {OutcomeUnknown} from '/clients/websocket-client.mjs';
const $=selector=>document.querySelector(selector);let client=null,generation=0,token='',connected=false;
function state(status){connected=status==='connected';$('#connection').textContent=status;for(const name of ['send','subscribe','unsubscribe'])$('#'+name).disabled=!connected;if(!connected){$('#snapshot').textContent='';$('#event').textContent='';}}
function stop(){generation++;client?.close();client=null;token='';$('#channels').textContent='';state('Disconnected');}
$('#stop').onclick=stop;
$('#login').onsubmit=async event=>{
 event.preventDefault();stop();const current=generation,bearer=$('#mode').value==='bearer',form=new FormData(event.currentTarget);
 const password=String(form.get('password'));$('[name=password]').value='';state('connecting');
 try{
  const response=await fetch('/demo/login',{method:'POST',headers:{'Content-Type':'application/json'},credentials:'include',body:JSON.stringify({Email:form.get('email'),Password:password,Bearer:bearer})});if(current!==generation)return;if(!response.ok)throw new Error('Login failed');const login=await response.json();token=login.tokens?.access_token??'';
  const headers=()=>bearer?{Authorization:`Bearer ${token}`}:{},credentials=bearer?'omit':'include';
  const connect=bearer?connectBearerWebSocket:connectCookieWebSocket;
  client=connect({url:'/broadcast/ws?channel=room.7',getToken:()=>token,refetch:async({signal})=>{const response=await fetch('/demo/state?channel=room.'+encodeURIComponent($('#room').value),{headers:headers(),credentials,signal,cache:'no-store'});if(!response.ok)throw new Error('State unavailable');return response.json();},onState:value=>{if(current!==generation)return;if(value.status==='snapshot'){$('#snapshot').textContent=JSON.stringify(value.value,null,2);return}if(value.status==='refetch_failed')return;state(value.status);if(value.status==='login_required'||value.status==='access_required'){token='';$('#channels').textContent='';}},onEvent:value=>{if(current===generation)$('#event').textContent=JSON.stringify(value,null,2);}});
  await client.ready();if(current===generation)$('#channels').textContent=client.channels().join(', ');
 }catch{if(current===generation)state('Sign in required');}
};
$('#chat').onsubmit=async event=>{event.preventDefault();const current=generation,active=client;if(!connected||!active)return;$('#outcome').textContent='Waiting for result';try{const result=await active.request('chat.send',{roomId:$('#room').value,text:$('#text').value});if(current===generation)$('#outcome').textContent='Completed: '+result.messageId;}catch(error){if(current===generation)$('#outcome').textContent=error instanceof OutcomeUnknown?'Outcome unknown. Check current state before trying again.':'Request rejected';}};
for(const operation of ['subscribe','unsubscribe'])$('#'+operation).onclick=async()=>{const current=generation;if(!connected||!client)return;try{const membership=await client[operation]([$('#channel').value]);if(current===generation)$('#channels').textContent=membership.join(', ');}catch(error){if(current===generation)$('#outcome').textContent=error instanceof OutcomeUnknown?'Membership outcome unknown. Reconnecting.':'Membership change rejected';}};
window.addEventListener('pagehide',stop,{once:true});
