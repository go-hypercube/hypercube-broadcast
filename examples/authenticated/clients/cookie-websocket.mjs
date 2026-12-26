import {connectWebSocket} from './websocket-client.mjs';
import {versionProtocol} from './websocket-protocol.mjs';
// Cookies are supplied by the browser's native WebSocket handshake. Origin is
// validated server-side; no arbitrary-header constructor is invented here.
export function connectCookieWebSocket(options){
 const fetch=options.environment?.fetch??globalThis.fetch.bind(globalThis);
 const probeURL=new URL(options.url,globalThis.location?.href??'http://localhost/');probeURL.protocol=probeURL.protocol==='wss:'?'https:':probeURL.protocol==='ws:'?'http:':probeURL.protocol;
 return connectWebSocket({...options,getProtocols:async()=>[versionProtocol],probe:({signal,channels})=>{const url=new URL(probeURL);url.searchParams.delete('channel');for(const ch of channels)url.searchParams.append('channel',ch);return fetch(url,{method:'HEAD',credentials:'include',cache:'no-store',signal});}});
}
