// Client retry hints are bounded to 250ms..30s. Equal-jitter backoff is
// base/2..base (initial base250ms), capped at30s; Retry-After can raise it.
export function clampRetry(value){return Math.min(30000,Math.max(250,value));}
export function retryAfter(value,now=Date.now()){
 if(typeof value!=='string'||value.trim()==='')return null;
 const raw=value.trim();if(/^\d+$/.test(raw))return clampRetry(Number(raw)*1000);
 if(/^[-+]?\d/.test(raw)&&!/[A-Za-z]/.test(raw))return null;
 const date=Date.parse(raw);return Number.isFinite(date)?Math.max(0,date-now):null;
}
export function retryDelay(attempt,hint=null,random=Math.random){
 const base=Math.min(30000,250*2**Math.min(32,Math.max(0,attempt)));
 const jitter=base/2+Math.min(1,Math.max(0,random()))*base/2;
 return Math.min(30000,Math.max(jitter,hint===null?0:clampRetry(hint)));
}
export function transient(status){return status===429||status>=500&&status<=599;}
export function safeURL(value){
 const parsed=new URL(value,globalThis.location?.href??'http://localhost/');
 if(!['http:','https:'].includes(parsed.protocol)||parsed.username||parsed.password||[...parsed.searchParams.keys()].some(key=>/^(token|access_token|refresh_token|authorization|password)$/i.test(key)))throw new Error('credentials in stream URLs are unsupported');
 return value;
}
