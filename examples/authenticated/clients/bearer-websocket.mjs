import {connectWebSocket} from './websocket-client.mjs';
import {versionProtocol} from './websocket-protocol.mjs';
import {safeURL} from './retry.mjs';
// Bearer credentials travel only on finite fetch requests. Each socket attempt
// obtains a new single-use ticket; only the version protocol may be selected.
export function connectBearerWebSocket(options){
 if(typeof options.getToken!=='function')throw new Error('getToken is required');
 const fetch=options.environment?.fetch??globalThis.fetch.bind(globalThis);
 const endpoint=new URL(options.url,globalThis.location?.href??'http://localhost/');endpoint.protocol=endpoint.protocol==='wss:'?'https:':endpoint.protocol==='ws:'?'http:':endpoint.protocol;
 const ticketURL=new URL(options.ticketURL??'/broadcast/ws-ticket',endpoint);
 safeURL(ticketURL.href);
 if(ticketURL.origin!==endpoint.origin||ticketURL.username||ticketURL.password)throw new Error('ticket exchange must use the gateway origin');
 return connectWebSocket({...options,getProtocols:async({signal,channels})=>{
  const token=await options.getToken();if(typeof token!=='string'||token===''){const error=new Error('Authentication required');error.status=401;throw error;}
  const response=await fetch(ticketURL,{method:'POST',credentials:'omit',cache:'no-store',headers:{Authorization:`Bearer ${token}`,'Content-Type':'application/json'},body:JSON.stringify({channels}),signal});
  if(!response.ok){const error=new Error('Ticket acquisition failed');error.status=response.status;error.retryAfter=response.headers.get('Retry-After');throw error;}
  const body=await boundedTicketJSON(response);if(typeof body.ticket!=='string'||!/^[A-Za-z0-9_-]{43}$/.test(body.ticket))throw new Error('Invalid ticket response');return [versionProtocol,'hypercube.ticket.'+body.ticket];
 },probe:async({signal,channels})=>{const url=new URL(endpoint);url.searchParams.delete('channel');for(const ch of channels)url.searchParams.append('channel',ch);const token=await options.getToken();return fetch(url,{method:'HEAD',credentials:'omit',cache:'no-store',headers:{Authorization:`Bearer ${token}`},signal});}});
}

async function boundedTicketJSON(response){
 if(!response.body)throw new Error('Invalid ticket response');const reader=response.body.getReader(),data=new Uint8Array(1024);let used=0;
 try{for(;;){const {done,value}=await reader.read();if(done)break;if(value.byteLength>1024-used)throw new Error('Oversized ticket response');data.set(value,used);used+=value.byteLength;}return JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(data.subarray(0,used)));}
 catch(error){await reader.cancel();throw error;}finally{reader.releaseLock();}
}
