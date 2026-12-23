// Gives the game the same claude.use() calls, backed by this server
(()=>{let ws,myId,ready,seq=0;const rooms={},wait={},q=[];
let uid;try{uid=localStorage.getItem('zr_uid')}catch(e){}if(!uid){uid='u'+Math.random().toString(36).slice(2,12);try{localStorage.setItem('zr_uid',uid)}catch(e){}}
const send=m=>{if(ws&&ws.readyState===1&&myId)ws.send(JSON.stringify(m));else if(m.t==='db')q.push(m)};
function connect(){ready=new Promise(ok=>{ws=new WebSocket(location.protocol.replace('http','ws')+'//'+location.host);
ws.onmessage=ev=>{const m=JSON.parse(ev.data);
if(m.t==='hi'){myId=m.id;for(const n in rooms){send({t:'join',r:n});send({t:'p',r:n,d:rooms[n].mine})}q.splice(0).forEach(send);ok()}
else if(m.t==='db'){const w=wait[m.i];delete wait[m.i];if(w)m.err?w[1](new Error(m.err)):w[0](m.res)}
else{const R=rooms[m.r];if(!R)return;const me=p=>({presence:p.presence,isMe:p.id===myId});
if(m.t==='peers'){R.last={peers:m.peers.map(me),left:m.left.map(me)};R.peer.forEach(f=>f(R.last))}
else(R.ev[m.k]||[]).forEach(f=>f({data:m.d,isMe:m.from===myId}))}};
ws.onclose=()=>{myId=null;setTimeout(connect,1500)}})}
const call=m=>new Promise((a,b)=>{const i=++seq;wait[i]=[a,b];send(Object.assign({t:'db',i},m))});
const snap=d=>({exists:!!d,data:()=>d});
const col=(p,w,n)=>({where:(...c)=>col(p,[...w,c],n),limit:k=>col(p,w,k),get:async()=>({docs:(await call({op:'query',p,w,n})).map(r=>({id:r.id,data:()=>r.data}))})});
const db={doc:p=>({get:async()=>snap(await call({op:'get',p})),set:v=>call({op:'set',p,v})}),collection:p=>col(p,[],0)};
function mkRoom(n){const R=rooms[n]={mine:{},peer:[],ev:{},last:null};send({t:'join',r:n});
const drop=(a,f)=>()=>{const i=a.indexOf(f);if(i>=0)a.splice(i,1)};
return{presence:d=>{Object.assign(R.mine,d);send({t:'p',r:n,d})},emit:(k,d)=>send({t:'e',r:n,k,d}),
on:(k,f)=>{const a=R.ev[k]||(R.ev[k]=[]);a.push(f);return drop(a,f)},onPeers:f=>{R.peer.push(f);if(R.last)f(R.last);return drop(R.peer,f)},
leave:async()=>{send({t:'leave',r:n});delete rooms[n]},join:async x=>mkRoom(x)}}
let main;window.claude={use:async k=>{await ready;if(k==='user')return{id:async()=>uid};if(k==='db')return db;if(k==='room')return main||(main=mkRoom(''));return null}};
connect()})();
