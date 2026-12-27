import tls from 'node:tls';
import {execFileSync} from 'node:child_process';
import {readFileSync} from 'node:fs';
import path from 'node:path';
import {randomBytes} from 'node:crypto';

// Real implicit-TLS SMTP for child servers. Each browser test owns the CA,
// listener and connections; production commands use their ordinary configuration.
export async function notificationSMTP(directory){
 const cert=path.join(directory,'smtp-ca.pem'),key=path.join(directory,'smtp-key.pem');
 execFileSync('openssl',['req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=localhost','-addext','subjectAltName=IP:127.0.0.1','-keyout',key,'-out',cert],{stdio:'ignore',timeout:10000});
 const sockets=new Set();
 const server=tls.createServer({key:readFileSync(key),cert:readFileSync(cert),minVersion:'TLSv1.2'},socket=>{
  sockets.add(socket);socket.setTimeout(10000,()=>socket.destroy());socket.on('error',()=>socket.destroy());socket.on('close',()=>sockets.delete(socket));
  socket.write('220 localhost ESMTP\r\n');let buffered='',data=false,size=0;
  socket.on('data',chunk=>{
   buffered+=chunk.toString();if(buffered.length>1<<20){socket.destroy();return;}
   for(let end;(end=buffered.indexOf('\r\n'))>=0;){
    const line=buffered.slice(0,end);buffered=buffered.slice(end+2);
    if(data){size+=line.length;if(size>1<<20){socket.destroy();return;}if(line==='.') {data=false;socket.write('250 accepted\r\n');}continue;}
    if(line.startsWith('EHLO')||line.startsWith('HELO'))socket.write('250 localhost\r\n');
    else if(line.startsWith('MAIL FROM:')||line.startsWith('RCPT TO:'))socket.write('250 OK\r\n');
    else if(line==='DATA'){data=true;size=0;socket.write('354 send message\r\n');}
    else if(line==='QUIT')socket.end('221 bye\r\n');
    else socket.write('500 unsupported\r\n');
   }
  });
 });
 server.on('tlsClientError',()=>{});
 await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(0,'127.0.0.1',resolve);});
 return {environment:{MAIL_FROM:'sender@example.test',MAIL_SMTP_ADDRESS:`127.0.0.1:${server.address().port}`,MAIL_SMTP_IMPLICIT_TLS:'true',MAIL_SMTP_USERNAME:'',MAIL_SMTP_PASSWORD:'',SSL_CERT_FILE:cert,NOTIFICATION_QUEUE_ENABLED:'true',JOB_PAYLOAD_REQUIRE_ALL:'false',JOB_PAYLOAD_ACTIVE_KEY_ID:'browser-jobs',JOB_PAYLOAD_KEYS:JSON.stringify({'browser-jobs':randomBytes(32).toString('base64')})},async close(){for(const socket of sockets)socket.destroy();await new Promise(resolve=>server.close(resolve));}};
}
