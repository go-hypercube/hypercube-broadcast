// One serialized authoritative refetch. Superseding invalidations abort the
// active request and coalesce into ONE pending fetch, never parallel work.
export function createResync({refetch,onState=()=>{}}){
 let closed=false,pending=false,running=false,version=0,controller=null;
 async function drain(){
  running=true;
  try{while(pending&&!closed){
   pending=false;const current=version;controller=new AbortController();const active=controller;
   try{const value=await refetch({signal:active.signal});if(!closed&&!active.signal.aborted&&current===version)onState({status:'snapshot',value});}
   catch{if(!closed&&!active.signal.aborted&&current===version)onState({status:'refetch_failed'});}
   finally{if(controller===active)controller=null;}
  }}finally{running=false;}
 }
 return {request(){if(closed)return;version++;pending=true;controller?.abort();if(!running)void drain();},close(){if(closed)return;closed=true;pending=false;version++;controller?.abort();}};
}
