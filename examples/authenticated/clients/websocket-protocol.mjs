// Strict, bounded validation of the version1 server protocol. No diagnostic
// cause or server-selected credential is accepted as transport authority.
export const versionProtocol='hypercube.broadcast.v1';
const encoder=new TextEncoder();
export const bytes=value=>encoder.encode(value).length;
const name=(s,max)=>typeof s==='string'&&s.length<=max&&/^[A-Za-z0-9][A-Za-z0-9._:-]*$/.test(s);
export const channel=s=>name(s,200);
export const action=s=>name(s,128);
export const canonicalID=s=>typeof s==='string'&&/^[1-9][0-9]*$/.test(s)&&s.length<=16&&Number.isSafeInteger(Number(s))&&Number(s)<=9007199254740991;
export function channels(value,max){if(!Array.isArray(value)||value.length>max||!value.every(channel)||new Set(value).size!==value.length)return false;return value.every((v,i)=>i===0||value[i-1]<v);}
function shape(v,keys){return v!==null&&typeof v==='object'&&!Array.isArray(v)&&Object.keys(v).length===keys.length&&keys.every(k=>Object.hasOwn(v,k));}
function strictJSON(raw){
 const value=JSON.parse(raw);let index=0,eventBytes=0;
 const space=()=>{while(/[ \t\n\r]/.test(raw[index]??'!'))index++;};
 const string=()=>{const start=index++;while(index<raw.length){if(raw[index]==='\\'){index+=2;continue;}if(raw[index++]==='"')break;}return JSON.parse(raw.slice(start,index));};
 // Application data is opaque valid JSON. Skip it iteratively so this scanner
 // neither changes the foundation payload contract nor recurses on its depth.
 function opaque(){space();if(raw[index]==='"'){string();return;}if(raw[index]==='{'||raw[index]==='['){let depth=0;do{const character=raw[index];if(character==='"'){string();continue;}index++;if(character==='{'||character==='[')depth++;else if(character==='}'||character===']')depth--;}while(depth>0);return;}while(index<raw.length&&!/[\s,}\]]/.test(raw[index]))index++;}
 function scan(depth,path=''){
  if(path==='data'||path==='event.data'){opaque();return;}
  if(depth>128)throw new Error('protocol depth');space();const start=index,first=raw[index];
  if(first==='"'){string();return;}
  if(first==='{'||first==='['){
   index++;space();const close=first==='{'?'}':']',seen=new Set();
   while(raw[index]!==close){
    let key='';if(first==='{'){space();key=string();if(seen.has(key))throw new Error('duplicate field');seen.add(key);space();index++;}
    scan(depth+1,path?path+'.'+key:key);space();if(raw[index]===','){index++;space();}else break;
   }
   index++;if(path==='event')eventBytes=bytes(raw.slice(start,index));return;
  }
  while(index<raw.length&&!/[\s,}\]]/.test(raw[index]))index++;
 }
 scan(0);return {value,eventBytes};
}

const reasons=new Set(['backend_unavailable','subscription_failed','invalid_backend_event','slow_consumer','lifetime','shutdown','unauthenticated','identity_changed','forbidden','recheck_failed']);
export function serverFrame(raw,limits){
 if(typeof raw!=='string'||raw.length>limits.frameBytes)throw new Error('invalid response');const size=bytes(raw);if(size>limits.frameBytes)throw new Error('oversize response');const {value:v,eventBytes}=strictJSON(raw);
 if(!v||typeof v.type!=='string')throw new Error('invalid envelope');
 switch(v.type){
 case 'stream.ready':if(!shape(v,['type','version','replay','retryMs','channels'])||v.version!==1||v.replay!==false||!Number.isSafeInteger(v.retryMs)||v.retryMs<1||!channels(v.channels,limits.maxChannels)||size>limits.controlBytes)throw new Error('invalid readiness');break;
 case 'stream.reset':case 'stream.end':if(!shape(v,['type','reason'])||!reasons.has(v.reason)||size>limits.controlBytes)throw new Error('invalid control');break;
 case 'broadcast':{
  const e=v.event;if(!shape(v,['type','event'])||!shape(e,['id','channel','name','time','data'])||typeof e.id!=='string'||!/^[-_A-Za-z0-9]{1,128}$/.test(e.id)||!channel(e.channel)||!action(e.name)||typeof e.time!=='string'||!Number.isFinite(Date.parse(e.time))||size>limits.maxEventBytes+64||eventBytes>limits.maxEventBytes)throw new Error('invalid event');break;
 }
 case 'result':if(!shape(v,['type','id','data'])||!canonicalID(v.id)||size>limits.maxResultBytes)throw new Error('invalid result');break;
 case 'error':if(!shape(v,['type','id','error'])||!canonicalID(v.id)||!shape(v.error,['code','message','outcome'])||typeof v.error.code!=='string'||!/^[a-z][a-z0-9_]{0,63}$/.test(v.error.code)||typeof v.error.message!=='string'||bytes(v.error.message)>256||!['rejected','unknown'].includes(v.error.outcome)||size>limits.maxResultBytes)throw new Error('invalid error');break;
 case 'subscribed':case 'unsubscribed':if(!shape(v,['type','id','channels'])||!canonicalID(v.id)||!channels(v.channels,limits.maxChannels)||size>limits.controlBytes)throw new Error('invalid membership');break;
 default:throw new Error('unknown response');
 }
 return v;
}
