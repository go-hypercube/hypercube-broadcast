import test from 'node:test';import assert from 'node:assert/strict';import { createResync } from './resync.mjs';
const settle=()=>new Promise(resolve=>setImmediate(resolve));
test('resync aborts superseded fetch, serializes work, discards old result',async()=>{
 const requests=[],states=[];const resync=createResync({refetch:({signal})=>new Promise(resolve=>requests.push({signal,resolve})),onState:value=>states.push(value)});
 resync.request();resync.request();resync.request();assert.equal(requests.length,1);assert.equal(requests[0].signal.aborted,true);requests[0].resolve('old');await settle();assert.equal(requests.length,2);requests[1].resolve('new');await settle();assert.deepEqual(states,[{status:'snapshot',value:'new'}]);resync.close();
});
test('stop aborts outstanding work and prevents future state updates',async()=>{
 let resolve,signal;const states=[];const resync=createResync({refetch:options=>{signal=options.signal;return new Promise(done=>{resolve=done})},onState:value=>states.push(value)});resync.request();resync.close();assert.equal(signal.aborted,true);resolve('old');await settle();resync.request();assert.deepEqual(states,[]);
});
