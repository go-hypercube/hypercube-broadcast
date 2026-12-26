import test from 'node:test';
import assert from 'node:assert/strict';
import { createSSEParser } from './sse-parser.mjs';

const encode = value => new TextEncoder().encode(value);
test('wire fixtures survive every byte split, UTF-8, CRLF/CR and BOM', () => {
  const wire='\uFEFF: heartbeat\r\nretry: 3000\r\n\r\nevent: broadcast\r\nid: abc123\r\ndata: {"text":\r\ndata: "مرحبا 🌍"}\r\n\r\nevent: stream.ready\rdata: {"replay":false}\r\r';
  const bytes=encode(wire);
  for(let cut=0;cut<=bytes.length;cut++){
    const frames=[];const parser=createSSEParser({maxEventBytes:65536,onFrame:frame=>frames.push(frame)});
    parser.feed(bytes.subarray(0,cut));parser.feed(bytes.subarray(cut));parser.finish();
    assert.equal(frames[0].retry,3000);assert.equal(frames[1].event,'broadcast');assert.equal(frames[1].id,'abc123');assert.deepEqual(frames[1].data,{text:'مرحبا 🌍'});assert.equal(frames[2].event,'stream.ready');assert.equal(frames.length,3);
  }
});
test('one byte chunks, comments, unknown fields, ID reset and unterminated discard',()=>{
 const frames=[];const parser=createSSEParser({onFrame:frame=>frames.push(frame)});
 for(const byte of encode(': ignored\nunknown: value\nid: retained\nevent: broadcast\ndata: {"a":1}\n\nid:\nid: bad\u0000id\ndata: {"a":2}\n\ndata: {"discard":true}'))parser.feed(Uint8Array.of(byte));
 parser.finish();assert.equal(frames.length,2);assert.equal(frames[0].id,'retained');assert.equal(frames[1].id,'');assert.deepEqual(frames[1].data,{a:2});
});
test('invalid UTF-8, JSON and encoded byte limits fail without unbounded buffering',()=>{
 for(const bytes of [Uint8Array.of(0xff,10),encode('data: no-json\n\n'),encode('data: "'+ 'é'.repeat(400)+'"\n\n'),encode(':'+ 'x'.repeat(600)+'\n\n')]){
  const parser=createSSEParser({maxEventBytes:32,onFrame(){assert.fail('invalid frame dispatched')}});assert.throws(()=>parser.feed(bytes));
 }
 const parser=createSSEParser({onFrame(){}});parser.feed(Uint8Array.of(0xe2,0x82));assert.throws(()=>parser.finish());
});
test('frame budget includes multiple individually short lines and CRLF bytes',()=>{
 const parser=createSSEParser({maxEventBytes:16,onFrame(){assert.fail('oversize frame dispatched')}});
 assert.throws(()=>parser.feed(encode((':'+ 'x'.repeat(100)+'\r\n').repeat(6))));
});
test('BOM stripping applies only at start and final incomplete frames are discarded',()=>{
 const frames=[];const parser=createSSEParser({onFrame:frame=>frames.push(frame)});parser.feed(encode('data: {}\n\n\uFEFFdata: {"ignored":true}\n\ndata: {"incomplete":1}\n'));parser.finish();assert.equal(frames.length,1);
});
test('CR-only live frames dispatch without another byte or EOF',()=>{
 const frames=[];const parser=createSSEParser({onFrame:frame=>frames.push(frame)});
 parser.feed(encode('data: {"first":true}\r\r'));assert.equal(frames.length,1);
 parser.feed(encode('\ndata: {"second":true}\r\n\r'));assert.equal(frames.length,2);
 parser.feed(encode('\n'));assert.equal(frames.length,2);
});
