// Chess Hub Server – ohne Zusatzpakete. Start: node server.js
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto'),zlib=require('zlib'),os=require('os');
const DATEI=fs.readdirSync(__dirname).filter(f=>/^chess_hub.*\.html$/i.test(f)).sort().pop();
if(!DATEI){console.log('Die chess_hub-HTML muss im selben Ordner liegen.');process.exit(1)}
const html=fs.readFileSync(path.join(__dirname,DATEI)),gz=zlib.gzipSync(html),PORT=process.env.PORT||8080,clients=new Set();
const server=http.createServer((req,res)=>{const z=/gzip/.test(req.headers['accept-encoding']||'');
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
   parts.push(p);if(!fin)continue;mq=Buffer.concat([mq,...parts]);parts=[];mqtt()}});
 function mqtt(){for(;;){let n=0,m=1,i=1,x;do{if(i>=mq.length)return;x=mq[i++];n+=(x&127)*m;m*=128}while(x&128);if(mq.length<i+n)return;
   const all=mq.subarray(0,i+n),b=all.subarray(i),type=all[0]>>4;mq=mq.subarray(i+n);
   if(type===1)send([32,2,0,0]);
   else if(type===8){c.topics.add(b.toString('utf8',4,4+b.readUInt16BE(2)));send([0x90,3,b[0],b[1],0])}
   else if(type===3){const t=b.toString('utf8',2,2+b.readUInt16BE(0));clients.forEach(o=>{if(o.topics.has(t)&&o.sock.writable)o.sock.write(frame(2,all))})}
   else if(type===12)send([0xD0,0])}}
 sock.on('error',()=>{});sock.on('close',()=>clients.delete(c))});
server.listen(PORT,()=>{console.log('Chess Hub läuft mit '+DATEI);console.log('Dieser PC:  http://localhost:'+PORT);
 Object.values(os.networkInterfaces()).flat().filter(a=>a.family==='IPv4'&&!a.internal).forEach(a=>console.log('Im WLAN:    http://'+a.address+':'+PORT))});
