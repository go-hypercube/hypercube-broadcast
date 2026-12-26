import test from 'node:test';import assert from 'node:assert/strict';
import { retryAfter, retryDelay, clampRetry } from './retry.mjs';
test('Retry-After seconds and dates; bounded equal jitter',()=>{
 const now=Date.UTC(2026,11,20);assert.equal(retryAfter('3',now),3000);assert.equal(retryAfter(new Date(now+4000).toUTCString(),now),4000);assert.equal(retryAfter('invalid',now),null);assert.equal(retryAfter('-1',now),null);
 assert.equal(retryDelay(0,null,()=>0),125);assert.equal(retryDelay(0,null,()=>1),250);assert.equal(retryDelay(100,null,()=>1),30000);assert.equal(retryDelay(0,3000,()=>0),3000);assert.equal(clampRetry(0),250);assert.equal(clampRetry(Infinity),30000);
});
