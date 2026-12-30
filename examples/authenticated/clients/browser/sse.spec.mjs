import {test,expect} from 'playwright/test';
import {notificationSMTP} from './notification-fixture.mjs';
import {spawn,execFileSync,execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {randomBytes} from 'node:crypto';
import net from 'node:net';

let smtp,directory,child,base,password,proxy,exit,worker,backend,namespace;
const sockets=new Set();let paused=false;
const endpoint=process.env.BROADCAST_TEST_REDIS_ADDR??'127.0.0.1:16379';
async function startProxy(){
 const [host,port]=endpoint.split(':');proxy=net.createServer(client=>{
  if(paused){client.destroy();return;}
  const remote=net.connect({host,port:Number(port)});sockets.add(client);sockets.add(remote);remote.setTimeout(5000,()=>remote.destroy());
  const finish=()=>{client.destroy();remote.destroy();sockets.delete(client);sockets.delete(remote);};client.on('error',finish);remote.on('error',finish);client.on('close',finish);remote.on('close',finish);
  remote.on('connect',()=>{remote.setTimeout(0);if(paused){finish();return;}client.pipe(remote);remote.pipe(client);});
 });await new Promise((resolve,reject)=>{proxy.once('error',reject);proxy.listen(0,'127.0.0.1',resolve);});return `127.0.0.1:${proxy.address().port}`;
}
function pause(){paused=true;for(const socket of sockets)socket.destroy();}
async function stop(){
 if(child&&child.exitCode===null&&child.signalCode===null){child.kill('SIGTERM');const kill=setTimeout(()=>child.kill('SIGKILL'),10000);try{const result=await exit;if(result.code!==0)throw new Error('SSE server failed graceful shutdown');}finally{clearTimeout(kill);}}
 if(smtp){await smtp.close();smtp=null;}pause();if(proxy)await new Promise(resolve=>proxy.close(resolve));if(directory)rmSync(directory,{recursive:true,force:true});
}
// Each test owns its server, database (including auth rate budgets), proxy and
// temporary binaries. Teardown joins the server and sockets before removing them.
test.beforeEach(async()=>{
 test.setTimeout(150000);
 child=null;proxy=null;exit=null;paused=false;
 directory=mkdtempSync(path.join(tmpdir(),'hypercube-browser-'));const binary=path.join(directory,'sse-server');password='Example-'+randomBytes(20).toString('hex');
 execFileSync('go',['build','-buildvcs=false','-race','-o',binary,'./cmd/sse'],{cwd:'..',env:{...process.env,GOTOOLCHAIN:'local'},timeout:120000,stdio:['ignore','pipe','pipe']});
 worker=path.join(directory,'worker');execFileSync('go',['build','-buildvcs=false','-race','-o',worker,'./cmd/worker'],{cwd:'..',env:{...process.env,GOTOOLCHAIN:'local'},timeout:120000,stdio:['ignore','pipe','pipe']});
 backend=await startProxy();namespace='browser-'+randomBytes(8).toString('hex');smtp=await notificationSMTP(directory);child=spawn(binary,['--driver','redis','--endpoint',backend,'--db',path.join(directory,'app.sqlite'),'--listen','127.0.0.1:0','--namespace',namespace,'--app-namespace','browser-auth','--seed','--recheck','20ms','--heartbeat','20ms'],{env:{...process.env,...smtp.environment,BROADCAST_EXAMPLE_KEY:randomBytes(32).toString('base64'),BROADCAST_EXAMPLE_PASSWORD:password,BROADCAST_USERNAME:process.env.BROADCAST_TEST_REDIS_USERNAME??'',BROADCAST_PASSWORD:process.env.BROADCAST_TEST_REDIS_PASSWORD??''},stdio:['ignore','pipe','pipe']});
 exit=new Promise(resolve=>child.once('exit',(code,signal)=>resolve({code,signal})));let output='',diagnostic='';child.stderr.on('data',data=>{if(diagnostic.length<65536)diagnostic+=data.toString().slice(0,65536-diagnostic.length);});
 base=await new Promise((resolve,reject)=>{const timer=setTimeout(()=>reject(new Error('server readiness timed out')),15000);child.once('error',error=>{clearTimeout(timer);reject(error);});child.once('exit',()=>{clearTimeout(timer);reject(new Error('server exited before readiness: '+diagnostic));});child.stdout.on('data',data=>{output+=data.toString();if(output.length>8192){clearTimeout(timer);reject(new Error('oversized readiness record'));return;}const end=output.indexOf('\n');if(end>=0){clearTimeout(timer);try{resolve('http://'+JSON.parse(output.slice(0,end)).listening);}catch{reject(new Error('invalid readiness record'));}}});});
});
test.afterEach(stop);
async function connect(page,bearer){
 await page.goto(base+(bearer?'/web/bearer.html':'/web/cookie.html'));
 await page.evaluate(async({bearer,password})=>{
  const response=await fetch('/demo/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({Email:'alice@example.test',Password:password,Bearer:bearer})});if(!response.ok)throw new Error('login failed');const login=await response.json();const token=login.tokens?.access_token;const headers=()=>bearer?{Authorization:`Bearer ${token}`}:{},credentials=bearer?'omit':'include';
  window.__states=[];window.__events=[];window.__refetches=0;
  const options={url:'/broadcast/events?channel=orders.42',refetch:async({signal})=>{window.__refetches++;const state=await fetch('/demo/state?channel=orders.42',{headers:headers(),credentials,signal,cache:'no-store'});if(!state.ok)throw new Error('state unavailable');return state.json();},onState:state=>window.__states.push(state),onEvent:event=>window.__events.push(event)};
  const module=await import(bearer?'/clients/bearer-sse.mjs':'/clients/cookie-sse.mjs');window.__client=bearer?module.connectBearerSSE({...options,getToken:()=>token}):module.connectCookieSSE(options);
  window.__publish=()=>fetch('/demo/publish',{method:'POST',headers:{...headers(),'Content-Type':'application/json'},credentials,body:JSON.stringify({channel:'orders.42'})}).then(response=>response.status);
  window.__revoke=()=>fetch('/demo/revoke',{method:'POST',headers:{...headers(),'Content-Type':'application/json'},credentials,body:'{}'}).then(response=>response.status);
 },{bearer,password});
 await page.waitForFunction(()=>window.__states.some(state=>state.status==='connected'));
 await page.waitForFunction(()=>window.__states.some(state=>state.status==='snapshot'));
}
for(const bearer of [false,true])test(`${bearer?'bearer streaming fetch':'native cookie EventSource'} publishes, refetches and stops on revocation`,async({page})=>{
 await connect(page,bearer);expect(await page.evaluate(()=>window.__publish())).toBe(204);await page.waitForFunction(()=>window.__events.length>=1);await page.waitForFunction(()=>window.__states.filter(state=>state.status==='snapshot').length>=2);
 expect(await page.evaluate(()=>window.__revoke())).toBe(204);await page.waitForFunction(()=>window.__states.some(state=>state.status==='login_required'));await page.evaluate(()=>window.__client.close());
});
test('native cookie reset refetches and reconnects after shared backend restoration',async({page})=>{
 await connect(page,false);const before=await page.evaluate(()=>window.__refetches);pause();await page.waitForFunction(()=>window.__states.some(state=>state.status==='reset'));paused=false;
 await page.waitForFunction(()=>window.__states.filter(state=>state.status==='connected').length>=2);await page.waitForFunction(before=>window.__refetches>before,before);await promisify(execFile)(worker,['--driver','redis','--endpoint',backend,'--namespace',namespace,'--id','browser-after-recovery'],{env:{...process.env,BROADCAST_USERNAME:process.env.BROADCAST_TEST_REDIS_USERNAME??'',BROADCAST_PASSWORD:process.env.BROADCAST_TEST_REDIS_PASSWORD??''},timeout:15000,maxBuffer:65536});await page.waitForFunction(()=>window.__events.some(event=>event.id==='browser-after-recovery'));await page.evaluate(()=>window.__client.close());
});
async function signInDemo(page){
 await page.locator('[name=password]').fill(password);
 const response=page.waitForResponse(response=>new URL(response.url()).pathname==='/demo/login'&&response.request().method()==='POST');
 await page.locator('#login button').click();
 expect((await response).status(),'demo login must succeed before waiting for a snapshot').toBe(200);
}
for(const bearer of [false,true])test(`demo ${bearer?'bearer':'cookie'} clears previous identity state and disables revoked publication`,async({page})=>{
 await page.goto(base+(bearer?'/web/bearer.html':'/web/cookie.html'));
 await page.locator('[name=email]').fill('alice@example.test');await signInDemo(page);
 await expect(page.locator('#snapshot')).toContainText('orders.42');await expect(page.locator('#publish')).toBeEnabled();
 await page.locator('#stop').click();await expect(page.locator('#snapshot')).toHaveText('');await expect(page.locator('#publish')).toBeDisabled();
 await signInDemo(page);await expect(page.locator('#snapshot')).toContainText('orders.42');
 // Cookie logout is server-authoritative; bearer revocation is exercised by the
 // client smoke above. A controlled membership removal is not needed for UI state.
 if(!bearer){expect(await page.evaluate(()=>fetch('/demo/revoke',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'}).then(r=>r.status))).toBe(204);await expect(page.locator('#status')).toHaveText('Sign in required');await expect(page.locator('#snapshot')).toHaveText('');await expect(page.locator('#publish')).toBeDisabled();}
});
