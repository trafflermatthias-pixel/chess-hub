// Chess Hub Server – ohne Zusatzpakete. Start: node server.js
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto'),zlib=require('zlib'),os=require('os');
const DATEI=fs.readdirSync(__dirname).filter(f=>/^chess_hub.*\.html$/i.test(f)).sort((a,b)=>fs.statSync(path.join(__dirname,a)).mtimeMs-fs.statSync(path.join(__dirname,b)).mtimeMs).pop();
if(!DATEI){console.log('Die chess_hub-HTML muss im selben Ordner liegen.');process.exit(1)}
const html=fs.readFileSync(path.join(__dirname,DATEI)),gz=zlib.gzipSync(html),PORT=process.env.PORT||8080,clients=new Set();
const DB=path.join(__dirname,'konten.json');let konten=new Map();
if(fs.existsSync(DB))konten=new Map(Object.entries(JSON.parse(fs.readFileSync(DB,'utf8'))));
const sha=x=>crypto.createHash('sha256').update(String(x)).digest('hex');
function speichern(){fs.writeFileSync(DB+'.tmp',JSON.stringify(Object.fromEntries(konten)));fs.renameSync(DB+'.tmp',DB)}
function konto(q){if(q.a==='liste'){const t=String(q.q||'').toLowerCase();return{ok:true,namen:[...konten].filter(([k])=>k.includes(t)).slice(0,20).map(([,e])=>e.user.name)}}
const k=String(q.name||'').trim().toLowerCase();if(!/^[\p{L}\p{N}_.\-]{3,16}$/u.test(k))return{ok:false,err:'name'};
 const e=konten.get(k);
 if(q.a==='finde'){const e=konten.get(k);if(!e)return{ok:true,p:null};const u=e.user;return{ok:true,p:{n:u.name,av:u.avatar||'',e:u.elo}}}
 if(q.a==='salt')return{ok:true,salt:e?e.user.salt:null};
 if(q.a==='reg'){if(e)return{ok:false,err:'da'};if(!q.user||!q.user.hash||String(q.user.name).toLowerCase()!==k)return{ok:false,err:'daten'};
  const user=Object.assign({},q.user),check=sha(user.hash);konten.set(k,{user,extra:q.extra||{},check,rev:1});speichern();return{ok:true,rev:1}}
 if(!e)return{ok:false,err:'fehlt'};
 if(sha(q.hash)!==e.check)return{ok:false,err:'pw'};
 const alles={user:e.user,extra:e.extra,rev:e.rev};
 if(q.a==='login')return Object.assign({ok:true},alles);
 if(q.a!=='save'||!q.user||!q.user.hash)return{ok:false,err:'daten'};
 if(q.rev!==e.rev)return Object.assign({ok:false,err:'alt'},alles);
 e.user=q.user;e.extra=q.extra||{};e.check=sha(q.user.hash);e.rev++;speichern();return{ok:true,rev:e.rev}}
const server=http.createServer((req,res)=>{
 if(req.method==='POST'&&req.url==='/api/konto'){const teile=[];let n=0;
  req.on('data',d=>{n+=d.length;if(n>5e6)req.destroy();else teile.push(d)});
  req.on('end',()=>{let a;try{a=konto(JSON.parse(Buffer.concat(teile)))}catch(e){console.log('Konto-Fehler:',e.message);a={ok:false,err:'daten'}}
   res.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(a))});return}
 const z=/gzip/.test(req.headers['accept-encoding']||'');
 res.writeHead(200,Object.assign({'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'},z?{'Content-Encoding':'gzip'}:{}));res.end(z?gz:html)});
function frame(op,data){const n=data.length;let h;if(n<126)h=Buffer.from([128|op,n]);else if(n<65536)h=Buffer.from([128|op,126,n>>8,n&255]);else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeUInt32BE(n,6)}return Buffer.concat([h,data])}
server.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key)return sock.destroy();
 const acc=crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+acc+'\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n');
 sock.setNoDelay(true);sock.setTimeout(90000,()=>sock.destroy());
 const c={sock,topics:new Set()};clients.add(c);let ws=Buffer.alloc(0),mq=Buffer.alloc(0),parts=[];
 const send=b=>sock.writable&&sock.write(frame(2,Buffer.from(b)));
 sock.on('data',d=>{ws=Buffer.concat([ws,d]);
  for(;;){if(ws.length<2)return;let n=ws[1]&127,o=2;if(n===126){if(ws.length<4)return;n=ws.readUInt16BE(2);o=4}else if(n===127){if(ws.length<10)return;n=Number(ws.readBigUInt64BE(2));o=10}
   if(n>1e6)return sock.destroy();if(ws.length<o+4+n)return;const m=ws.subarray(o,o+4),p=Buffer.from(ws.subarray(o+4,o+4+n));for(let i=0;i<n;i++)p[i]^=m[i&3];
   const fin=ws[0]&128,op=ws[0]&15;ws=ws.subarray(o+4+n);
   if(op===8)return sock.end();if(op===9){sock.write(frame(10,p));continue}if(op===10)continue;
   parts.push(p);if(!fin)continue;mq=Buffer.concat([mq,...parts]);parts=[];try{mqtt()}catch(e){return sock.destroy()}}});
 function niemand(x){let m;try{m=JSON.parse(x)}catch(e){return}if(!m||m.k!=='syn')return;
  const t=Buffer.from('chesshub-r2/'+m.sid),p=Buffer.concat([Buffer.from([0,t.length]),t,Buffer.from(JSON.stringify({k:'none',c:m.c,i:crypto.randomUUID()}))]);
  const h=[0x30];let n=p.length;do{let y=n%128;n=n/128|0;h.push(n?y|128:y)}while(n);send(Buffer.concat([Buffer.from(h),p]))}
 function mqtt(){for(;;){let n=0,m=1,i=1,x;do{if(i>=mq.length)return;x=mq[i++];n+=(x&127)*m;m*=128}while(x&128);if(mq.length<i+n)return;
   const all=mq.subarray(0,i+n),b=all.subarray(i),type=all[0]>>4;mq=mq.subarray(i+n);
   if(type===1)send([32,2,0,0]);
   else if(type===8){c.topics.add(b.toString('utf8',4,4+b.readUInt16BE(2)));send([0x90,3,b[0],b[1],0])}
   else if(type===3){const l=b.readUInt16BE(0),t=b.toString('utf8',2,2+l);let da=false;clients.forEach(o=>{if(o.topics.has(t)&&o.sock.writable){da=true;o.sock.write(frame(2,all))}});if(!da)niemand(b.toString('utf8',2+l))}
   else if(type===12)send([0xD0,0])}}
 sock.on('error',()=>{});sock.on('close',()=>clients.delete(c))});
server.listen(PORT,()=>{console.log('Chess Hub läuft mit '+DATEI);console.log('Dieser PC:  http://localhost:'+PORT);
 Object.values(os.networkInterfaces()).flat().filter(a=>a.family==='IPv4'&&!a.internal).forEach(a=>console.log('Im WLAN:    http://'+a.address+':'+PORT))});
