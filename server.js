const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const FILE=process.env.DATA_FILE||path.join(__dirname,'data.json');
let db={};try{db=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch(e){}
let st=null;const save=()=>{if(!st)st=setTimeout(()=>{st=null;fs.writeFile(FILE,JSON.stringify(db),e=>{if(e)console.error(e)})},500)};
const PUB={'/':['index.html','text/html; charset=utf-8'],'/shim.js':['shim.js','text/javascript; charset=utf-8'],'/manifest.json':['manifest.json','application/manifest+json'],'/icon-192.png':['icon-192.png','image/png'],'/icon-512.png':['icon-512.png','image/png'],'/.well-known/assetlinks.json':['assetlinks.json','application/json']};
const srv=http.createServer((q,s)=>{const f=PUB[q.url.split('?')[0]];if(!f||!fs.existsSync(path.join(__dirname,'public',f[0]))){s.writeHead(404);return s.end('Not found')}s.writeHead(200,{'content-type':f[1],'cache-control':'no-cache'});fs.createReadStream(path.join(__dirname,'public',f[0])).pipe(s)});
const rooms=new Map(),dirty=new Map();let next=1;
const room=n=>{let r=rooms.get(n);if(!r)rooms.set(n,r=new Set());return r};
const send=(w,m)=>{if(w.readyState===1)w.send(JSON.stringify(m))};
const mark=(n,left)=>{const l=dirty.get(n)||[];if(left)l.push(left);dirty.set(n,l)};
const info=(w,n)=>({id:w.id,presence:w.pr.get(n)||{}});
setInterval(()=>{for(const [n,left] of dirty){const r=rooms.get(n);if(!r)continue;const peers=[...r].map(w=>info(w,n));for(const w of r)send(w,{t:'peers',r:n,peers,left});if(!r.size)rooms.delete(n)}dirty.clear()},50);
function leave(w,n){const r=rooms.get(n);if(!r||!r.delete(w))return;mark(n,info(w,n));w.pr.delete(n)}
function query(m){
if(m.op==='get')return db[m.p]||null;
if(m.op==='set'){const old=db[m.p];if(m.p.startsWith('names/')&&old&&old.hash&&old.hash!==m.v.hash)throw new Error('taken');db[m.p]=m.v;save();return true}
const pre=m.p+'/',ok=d=>m.w.every(([f,op,v])=>op==='=='?d[f]===v:op==='>='?d[f]>=v:op==='<'?d[f]<v:false);
return Object.keys(db).filter(k=>k.startsWith(pre)&&ok(db[k])).slice(0,m.n||100).map(k=>({id:k.slice(pre.length),data:db[k]}))}
new WebSocketServer({server:srv,maxPayload:65536}).on('connection',w=>{w.id='c'+next++;w.pr=new Map();w.live=true;send(w,{t:'hi',id:w.id});
w.on('pong',()=>w.live=true);w.on('error',()=>{});
w.on('message',raw=>{try{const m=JSON.parse(raw),n=String(m.r||'');
if(m.t==='join'){room(n).add(w);mark(n)}
else if(m.t==='leave')leave(w,n);
else if(m.t==='p'){if(room(n).has(w)){w.pr.set(n,Object.assign({},w.pr.get(n),m.d));mark(n)}}
else if(m.t==='e'){const r=rooms.get(n);if(r&&r.has(w))for(const o of r)send(o,{t:'e',r:n,k:m.k,d:m.d,from:w.id})}
else if(m.t==='db'){try{send(w,{t:'db',i:m.i,res:query(m)})}catch(e){send(w,{t:'db',i:m.i,err:e.message})}}
}catch(e){}});
w.on('close',()=>{for(const n of [...rooms.keys()])leave(w,n)});w.wss=true;all.add(w);w.on('close',()=>all.delete(w))});
const all=new Set();setInterval(()=>{for(const w of all){if(!w.live){w.terminate();continue}w.live=false;w.ping()}},25000);
srv.listen(process.env.PORT||3000,()=>console.log('Zone Royale: http://localhost:'+(process.env.PORT||3000)));
