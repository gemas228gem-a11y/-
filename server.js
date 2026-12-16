'use strict';
const http=require('node:http'),fs=require('node:fs'),path=require('node:path');
const {WebSocketServer,WebSocket}=require('ws');
const html=fs.readFileSync(path.join(__dirname,'index.html'));
const server=http.createServer((req,res)=>{
 const pathname=req.url.split('?')[0];
 if(pathname!=='/'&&pathname!=='/index.html'){res.writeHead(404);return res.end()}
 res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'no-referrer'});
 res.end(html)
});
const sockets=new WebSocketServer({server,path:'/game',maxPayload:65536,perMessageDeflate:false});
const rooms=new Map();
const valid=v=>typeof v==='string'&&/^[a-f0-9]{32}$/.test(v);
function send(s,obj){
 if(s?.readyState===WebSocket.OPEN&&s.bufferedAmount<131072)s.send(JSON.stringify(obj))
}
sockets.on('connection',(s,req)=>{
 let room,role,other,id,count=0,last=Date.now();
 try{if(req.headers.origin&&new URL(req.headers.origin).host!==req.headers.host)return s.close(1008)}catch{return s.close(1008)}
 s.alive=true;s.on('pong',()=>s.alive=true);s.on('error',()=>s.terminate());
 const deadline=setTimeout(()=>{if(!room)s.terminate()},10000);
 function fail(code){send(s,{error:code});s.close()}
 s.on('message',(raw,binary)=>{
 if(s.readyState!==WebSocket.OPEN)return;
 const now=Date.now();
 if(now-last>=1000){last=now;count=0}
 if(binary||++count>110||(!room&&raw.length>512)||role==='guest'&&raw.length>2048)return s.close(1008);
 let v;
 try{v=JSON.parse(raw.toString())}catch{return s.close(1007)}
 if(!v||typeof v!=='object')return;
 if(!room){
 if(!valid(v.id)||!valid(v.key)||!['host','guest'].includes(v.role))return fail(400);
 id=v.id;role=v.role;other=role==='host'?'guest':'host';
 let r=rooms.get(id);
 if(!r){
 if(role!=='host')return fail(404);
 if(rooms.size>=256)return fail(503);
 r={hostKey:v.key};rooms.set(id,r)
 }
 if(r[role+'Key']&&r[role+'Key']!==v.key)return fail(409);
 if(role==='guest'&&r.guest&&r.guest.readyState===1)return fail(409);
 if(r[role])r[role].terminate();
 room=r;r[role+'Key']=v.key;r[role]=s;
 clearTimeout(deadline);clearTimeout(r[role+'Timeout']);
 send(s,{ok:true});send(r[other],{ready:true});return
 }
 if(room[role]!==s)return;
 if(v.ping!==undefined){send(s,{pong:v.ping});return}
 if(v.payload&&typeof v.payload==='object')send(room[other],{payload:v.payload})
 });
 s.on('close',()=>{
 clearTimeout(deadline);
 if(!room||room[role]!==s)return;
 room[role]=null;send(room[other],{away:true});
 room[role+'Timeout']=setTimeout(()=>{
 if(rooms.get(id)!==room||room[role])return;
 if(role==='guest')room.guestKey=null;
 else{rooms.delete(id);send(room.guest,{error:404});room.guest?.close()}
 },role==='guest'?16000:60000);
 })
});
setInterval(()=>{for(const s of sockets.clients){if(!s.alive){s.terminate();continue}s.alive=false;s.ping()}},20000).unref();
server.listen(Number(process.env.PORT||10000),'0.0.0.0',()=>console.log('Borovaya ready',server.address().port));
