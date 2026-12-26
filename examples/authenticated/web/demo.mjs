import {connectCookieSSE} from '/clients/cookie-sse.mjs';
import {connectBearerSSE} from '/clients/bearer-sse.mjs';
const bearer=document.body.dataset.mode==='bearer',form=document.querySelector('#login'),status=document.querySelector('#status'),snapshot=document.querySelector('#snapshot'),publish=document.querySelector('#publish'),stop=document.querySelector('#stop');
let controller=null,client=null,token='',pending=false,connectedChannel='';
const channelInput=document.querySelector('#channel');
const headers=()=>bearer?{Authorization:`Bearer ${token}`}:{},credentials=bearer?'omit':'include';
function disconnect(){controller?.abort();client?.close();controller=null;client=null;publish.disabled=stop.disabled=true;token='';connectedChannel='';channelInput.disabled=false;snapshot.textContent='';}
form.addEventListener('submit',async event=>{
 event.preventDefault();if(pending)return;disconnect();pending=true;form.querySelector('button').disabled=true;const own=new AbortController();controller=own;const fields=new FormData(form),channel=document.querySelector('#channel').value;
 try{
  const response=await fetch('/demo/login',{method:'POST',headers:{'Content-Type':'application/json'},credentials:'include',body:JSON.stringify({Email:fields.get('email'),Password:fields.get('password'),Bearer:bearer}),signal:own.signal});
  if(!response.ok)throw new Error('Sign-in failed');const login=await response.json();if(own.signal.aborted)return;token=login.tokens?.access_token??'';form.elements.password.value='';connectedChannel=channel;channelInput.disabled=true;
  const options={url:'/broadcast/events?channel='+encodeURIComponent(channel),signal:own.signal,refetch:async({signal})=>{const state=await fetch('/demo/state?channel='+encodeURIComponent(channel),{headers:headers(),credentials,cache:'no-store',signal});if(!state.ok)throw new Error('State unavailable');return state.json();},onState:state=>{if(own.signal.aborted)return;if(state.status==='snapshot')snapshot.textContent=JSON.stringify(state.value,null,2);else {const terminal=['login_required','access_required','configuration_error','protocol_error','token_error'].includes(state.status);if(terminal){disconnect();}status.textContent=({connected:'Connected',retrying:'Reconnecting',login_required:'Sign in required',access_required:'Access required',reset:'Reloading state',refetch_failed:'State unavailable',closed:'Disconnected'})[state.status]??'Connection error';}},onEvent(){}};
  const opened=bearer?connectBearerSSE({...options,getToken:()=>token}):connectCookieSSE(options);if(own.signal.aborted){void opened.close();return;}client=opened;publish.disabled=stop.disabled=false;
 }catch(error){if(!own.signal.aborted)status.textContent=error.message;}finally{pending=false;form.querySelector('button').disabled=false;}
});
publish.addEventListener('click',async()=>{if(!controller)return;publish.disabled=true;try{const response=await fetch('/demo/publish',{method:'POST',headers:{...headers(),'Content-Type':'application/json'},credentials,body:JSON.stringify({channel:connectedChannel}),signal:controller.signal});if(!response.ok)status.textContent='Update outcome unavailable';}catch{status.textContent='Update outcome unavailable';}finally{if(controller)publish.disabled=false;}});
stop.addEventListener('click',()=>{disconnect();status.textContent='Disconnected';});window.addEventListener('pagehide',disconnect);
