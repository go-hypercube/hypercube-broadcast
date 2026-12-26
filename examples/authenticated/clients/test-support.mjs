import assert from 'node:assert/strict';
export const settle=()=>new Promise(resolve=>setImmediate(resolve));
export function fixture(){
 const sources=[],timers=new Map(),requests=[];let nextID=0,now=Date.UTC(2026,11,20),respond=async()=>new Response(null,{status:204});
 class EventSource{
  constructor(url,options){this.url=url;this.options=options;this.readyState=0;this.listeners=new Map();sources.push(this);assert.ok(sources.filter(source=>source.readyState!==2).length<=1,'parallel EventSources');}
  addEventListener(kind,callback){this.listeners.set(kind,callback);}
  close(){this.readyState=2;}
  emit(kind,value){this.listeners.get(kind)?.({data:JSON.stringify(value)});}
  error(state){this.readyState=state;this.onerror?.();}
 }
 return {sources,timers,requests,respond(callback){respond=callback;},environment:{EventSource,fetch:async(url,options)=>{requests.push({url,...options});return respond(url,options);},now:()=>now,random:()=>0,setTimeout(callback,delay){assert.equal(timers.size,0,'parallel retry timers');const id=++nextID;timers.set(id,{callback,delay});return id;},clearTimeout(id){timers.delete(id);}},async fire(){assert.equal(timers.size,1);const [id,timer]=timers.entries().next().value;timers.delete(id);now+=timer.delay;timer.callback();await settle();}};
}
export function stream(){let controller,canceled=0;const body=new ReadableStream({start(value){controller=value;},cancel(){canceled++;}});return {response:new Response(body,{headers:{'Content-Type':'text/event-stream; charset=utf-8'}}),send(text){controller.enqueue(new TextEncoder().encode(text));},sendBytes(bytes){controller.enqueue(bytes);},end(){controller.close();},get canceled(){return canceled;}};}
