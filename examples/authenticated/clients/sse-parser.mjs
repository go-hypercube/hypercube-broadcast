// Incremental byte framing retains partial UTF-8 across feed boundaries. Lines
// are decoded only when complete, with fatal validation, so no partial codepoint
// is lost. Raw line and whole wire-frame bytes (including CRLF) are bounded.
export function createSSEParser({maxEventBytes=65536,onFrame}){
 if(!Number.isSafeInteger(maxEventBytes)||maxEventBytes<1||maxEventBytes>Number.MAX_SAFE_INTEGER-512||typeof onFrame!=='function')throw new TypeError('invalid SSE parser options');
 const limit=maxEventBytes+512,line=new Uint8Array(limit),decoder=new TextDecoder('utf-8',{fatal:true,ignoreBOM:true});
 let length=0,total=0,pendingCR=false,crTotal=0,first=true,finished=false,data=[],event='',lastID='',retry=null;
 function clearFrame(){total=0;data=[];event='';retry=null;}
 function count(){if(++total>limit)throw new Error('SSE frame exceeds byte limit');}
 function endLine(){
  let text=decoder.decode(line.subarray(0,length));length=0;
  if(first){first=false;if(text.startsWith('\uFEFF'))text=text.slice(1);}
  if(text===''){
   const frame={event:event||'message',id:lastID};
   if(retry!==null)frame.retry=retry;
   if(data.length){frame.data=JSON.parse(data.join('\n'));clearFrame();onFrame(frame);}
   else if(retry!==null){const hint={retry};clearFrame();onFrame(hint);}else clearFrame();
   return;
  }
  if(text.startsWith(':'))return;
  const colon=text.indexOf(':');const field=colon<0?text:text.slice(0,colon);let value=colon<0?'':text.slice(colon+1);if(value.startsWith(' '))value=value.slice(1);
  switch(field){case 'event':event=value;break;case 'data':data.push(value);break;case 'id':if(!value.includes('\u0000'))lastID=value;break;case 'retry':if(/^\d+$/.test(value))retry=Number(value);break;}
 }
 return {
  feed(bytes){
   if(finished)throw new Error('SSE parser is finished');if(!(bytes instanceof Uint8Array))throw new TypeError('SSE input must be bytes');
   for(const byte of bytes){
    if(pendingCR){pendingCR=false;if(byte===10){if(crTotal>=limit)throw new Error('SSE frame exceeds byte limit');if(total)count();continue;}}
    count();if(byte===13){pendingCR=true;crTotal=total;endLine();}else if(byte===10){endLine();}else{if(length>=limit)throw new Error('SSE line exceeds byte limit');line[length++]=byte;}
   }
  },
  finish(){if(finished)return;finished=true;pendingCR=false;if(length)decoder.decode(line.subarray(0,length));length=0;clearFrame();}
 };
}
