import {test,expect} from 'playwright/test';
import {notificationSMTP} from './notification-fixture.mjs';
import {spawn,execFileSync} from 'node:child_process';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {randomBytes} from 'node:crypto';
let smtp,directory,child,base,password,exit;
test.beforeEach(async()=>{
 test.setTimeout(150000);directory=mkdtempSync(path.join(tmpdir(),'hypercube-ws-browser-'));const binary=path.join(directory,'gateway');password='Example-'+randomBytes(16).toString('hex');
 execFileSync('go',['build','-buildvcs=false','-race','-o',binary,'./cmd/websocket'],{cwd:'..',env:{...process.env,GOTOOLCHAIN:'local'},timeout:120000,stdio:['ignore','pipe','pipe']});
 smtp=await notificationSMTP(directory);child=spawn(binary,['--driver','redis','--endpoint',process.env.BROADCAST_TEST_REDIS_ADDR??'127.0.0.1:16379','--db',path.join(directory,'app.sqlite'),'--listen','127.0.0.1:0','--namespace','ws-browser-'+randomBytes(8).toString('hex'),'--app-namespace','browser-auth','--seed','--recheck','20ms','--heartbeat','100ms'],{env:{...process.env,...smtp.environment,BROADCAST_EXAMPLE_KEY:randomBytes(32).toString('base64'),BROADCAST_EXAMPLE_TICKET_KEY:randomBytes(32).toString('base64'),BROADCAST_EXAMPLE_PASSWORD:password},stdio:['ignore','pipe','pipe']});
 exit=new Promise(resolve=>child.once('exit',(code,signal)=>resolve({code,signal})));let output='',diagnostic='';child.stderr.on('data',data=>{if(diagnostic.length<65536)diagnostic+=data.toString().slice(0,65536-diagnostic.length);});
 base=await new Promise((resolve,reject)=>{const timer=setTimeout(()=>reject(new Error('gateway readiness timed out')),15000);child.once('error',error=>{clearTimeout(timer);reject(error)});child.once('exit',()=>{clearTimeout(timer);reject(new Error('gateway exited: '+diagnostic))});child.stdout.on('data',data=>{output+=data.toString();if(output.length>8192){clearTimeout(timer);reject(new Error('oversize readiness'));return}const end=output.indexOf('\n');if(end>=0){clearTimeout(timer);try{resolve('http://'+JSON.parse(output.slice(0,end)).listening)}catch{reject(new Error('invalid readiness'))}}});});
});
test.afterEach(async()=>{try{if(child&&child.exitCode===null&&child.signalCode===null){child.kill('SIGTERM');const kill=setTimeout(()=>child.kill('SIGKILL'),10000);try{const result=await exit;expect(result.code,'gateway graceful shutdown').toBe(0)}finally{clearTimeout(kill)}}}finally{if(smtp){await smtp.close();smtp=null;}if(directory)rmSync(directory,{recursive:true,force:true});child=null;directory=null;}});
for(const mode of ['cookie','bearer'])test(`real ${mode} WebSocket requests, subscriptions, broadcasts and credential revocation`,async({page})=>{
 page.on('pageerror',error=>console.error('WebSocket smoke page error:',error.message));
 await page.goto(base+'/web/websocket.html');await page.locator('#mode').selectOption(mode);await page.locator('[name=password]').fill(password);await page.locator('#login button').click();await expect(page.locator('#connection')).toHaveText('connected');await expect(page.locator('#snapshot')).toContainText('room.7');
 await page.locator('#text').fill('Browser hello');await page.locator('#send').click();await expect(page.locator('#outcome')).toContainText('Completed:');await expect(page.locator('#event')).toContainText('chat.created');await expect(page.locator('#snapshot')).toContainText('1');
 await page.locator('#unsubscribe').click();await expect(page.locator('#channels')).toHaveText('');await page.locator('#subscribe').click();await expect(page.locator('#channels')).toHaveText('room.7');
 // Cookie revocation is performed with the same browser cookie. Ticket-mode
 // server revocation is exercised via the native integration/Node suites.
 if(mode==='cookie'){expect(await page.evaluate(()=>fetch('/demo/revoke',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'}).then(r=>r.status))).toBe(204);await expect(page.locator('#connection')).toHaveText('login_required');await expect(page.locator('#send')).toBeDisabled();await expect(page.locator('#snapshot')).toHaveText('');}
 await page.locator('#stop').click();await expect(page.locator('#send')).toBeDisabled();
});
