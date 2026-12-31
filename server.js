'use strict';
// REALLY V18 – synchronizacja 25 Hz, rezerwacja sesji i powrót po rozłączeniu.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const rooms = new Map();
const PROTOCOL = 18, TICK = 40, SESSION_TTL = 45000;
const server = http.createServer((req, res) => {
  const url = (req.url || '').split('?')[0];
  if (url !== '/' && url !== '/really.html') {
    res.writeHead(404); return res.end('Not found');
  }
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.setHeader('Cache-Control', 'no-cache');
  const stream = fs.createReadStream(path.join(__dirname, 'really.html'));
  stream.on('error', () => { if (!res.headersSent) res.statusCode = 500; res.end('Brak pliku really.html'); });
  stream.pipe(res);
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8192, perMessageDeflate: false });
const safeInt = v => Number.isSafeInteger(v) && v >= 0;
const vec = (v, n, max=1000) => Array.isArray(v) && v.length === n && v.every(x => Number.isFinite(x) && Math.abs(x) <= max);
const clamp = (v,a,b) => Math.max(a,Math.min(b,v));
const finite = v => typeof v === 'number' && Number.isFinite(v);
function send(ws, data, snapshot=false) {
  if (!ws || ws.readyState !== 1 || (snapshot && ws.bufferedAmount > 64000)) return;
  try { ws.send(JSON.stringify(data)); } catch (_) { ws.terminate(); }
}
function releaseSeats(room,p) {
  p.ride=null;p.rideSeat=null;
  for(const other of room.players.values())if(other.ride===p.id){other.ride=null;other.rideSeat=null;}
}
function drop(room,p) {
  releaseSeats(room,p);
  room.players.delete(p.id);
  if(p.ws){p.ws.room=null;p.ws=null;}
  if(!room.players.size)rooms.delete(room.code);
}
function leave(ws) {
  const room=ws.room,p=room?.players.get(ws.id);
  if(p?.ws===ws)drop(room,p);
  ws.room=null;
}
function detach(ws,now=Date.now()) {
  const room=ws.room,p=room?.players.get(ws.id);
  ws.room=null;
  if(!p||p.ws!==ws)return;
  releaseSeats(room,p);
  p.ws=null;p.state=null;p.echo=null;p.disconnectedAt=now;
}
function prune(room,now){
  for(const p of room.players.values()){
    if(!p.ws&&now-p.disconnectedAt>=SESSION_TTL)drop(room,p);
  }
}
function publicInfo(room){
  return {code:room.code,map:room.map,count:[...room.players.values()].filter(p=>p.ws).length,limit:room.limit,reserved:room.players.size};
}
function receipt(room,p){
 return {protocol:PROTOCOL,code:room.code,map:room.map,id:p.id,slot:p.slot,token:p.token,limit:room.limit,lastSeq:p.seq,rideRev:p.rideRev};
}
function cleanLook(a){
 a=a&&typeof a==='object'?a:{};
 const hex=v=>typeof v==='string'&&/^#[0-9a-f]{6}$/i.test(v)?v.toLowerCase():null;
 return {paint:hex(a.paint),outfit:hex(a.outfit),helmetColor:hex(a.helmetColor)||'#f0f0f0',helmet:['none','open','full'].includes(a.helmet)?a.helmet:'none',finish:['original','matte','gloss'].includes(a.finish)?a.finish:'original'};
}
function cleanSledPose(s){
  if(s.sled!==true)return null;
  const a=s.sledPose;
  if(vec(a,6,1500)&&Math.hypot(a[0]-s.car[0],a[1]-s.car[1],a[2]-s.car[2])<=9){
    return [a[0],a[1],a[2],Math.atan2(Math.sin(a[3]),Math.cos(a[3])),clamp(a[4],-1.2,1.2),clamp(a[5],-1.2,1.2)];
  }
  const rear=VEHICLE_REAR[s.vehicle]+2.6;
  return [s.car[0]+Math.sin(s.car[3])*rear,s.car[1],s.car[2]+Math.cos(s.car[3])*rear,s.car[3],0,0];
}
function stateOf(d, p, now) {
  const s = d.state;
  if (!s || !safeInt(d.seq) || !finite(d.sentAt) || !safeInt(s.reset) || !safeInt(s.rideRev) ||
      !vec(s.car,7,1500) || !vec(s.person,4,1500) || !vec(s.wheelY,4,10) || !vec(s.walk,4,Math.PI) ||
      ![0,1,2,3,4,5].includes(s.vehicle) || ![0,1,2].includes(s.skin) ||
      !finite(s.speed) || !finite(s.steer) || !finite(s.hoodAngle)) return null;
  return { id:p.id, slot:p.slot, nick:p.nick, seq:d.seq, t:now,
    car:s.car, person:s.person, wheelY:s.wheelY, walk:s.walk,
    vehicle:s.vehicle, skin:s.skin, look:cleanLook(s.look), sled:s.sled===true, sledPose:cleanSledPose(s), inCar:s.inCar === true, speed:clamp(s.speed,-20,60),
    steer:clamp(s.steer,-.7,.7), hood:s.hood === true, hoodAngle:clamp(s.hoodAngle,-1.2,0),
    reset:s.reset, rideRev:s.rideRev, ride:null,rideSeat:null };
}
const VEHICLE_REAR=[1.96,2.18,1.85,2.14,2.40,2.40];
function seatAllowed(s,seat){
  if(!s)return false;
  if(seat===3)return s.sled===true;
  if(s.vehicle===2)return seat===1;
  return [0,3,4,5].includes(s.vehicle)&&[0,1,2].includes(seat);
}
function canRide(room,p,target,seat,now) {
  const s=p.state, q=target?.state;
  if (!p.ws || !target?.ws || !s || !q || p===target || s.inCar || !q.inCar || !seatAllowed(q,seat) ||
      now-q.t>2000 || Math.abs(q.speed)>=1.5) return false;
  const base=seat===3?q.sledPose:q.car;
  if(!base)return false;
  const dx=s.person[0]-base[0], dz=s.person[2]-base[2], yaw=base[3];
  const x=dx*Math.cos(yaw)-dz*Math.sin(yaw), z=dx*Math.sin(yaw)+dz*Math.cos(yaw);
  if(Math.abs(s.person[1]-base[1])>1.8)return false;
  if(seat===3){
    if(Math.abs(x)>2.15||Math.abs(z)>1.2)return false;
  }else if(q.vehicle===2&&seat===1){
    if(x>=-.8||x<=-3.6||Math.abs(z-.65)>=1.0)return false;
  }else{
    const side=seat===1?-1:1,door=seat===0?-.5:.62;
    if(side*x<.65||side*x>4.1||Math.abs(z-door)>1.12)return false;
  }
  return ![...room.players.values()].some(other=>other!==p && other.ride===target.id && other.rideSeat===seat);
}
function reconcile(room,now) {
  for (const p of room.players.values()) {
    if (!p.ride) continue;
    const target=room.players.get(p.ride);
    if (!p.state || p.state.inCar || now-p.state.t>5000 || !target?.state || !target.state.inCar ||
        !seatAllowed(target.state,p.rideSeat) || now-target.state.t>5000) {p.ride=null;p.rideSeat=null;}
  }
}
function updateState(ws,d,now) {
  const room=ws.room,p=room?.players.get(ws.id);
  if (!p || p.ws!==ws || d.seq<=p.seq || now-p.lastStateAt<15) return;
  const s=stateOf(d,p,now);
  if (!s) return;
  p.seq=d.seq; p.lastStateAt=now; p.echo=d.sentAt; p.state=s;
  if(room.map===3&&s.inCar&&Array.isArray(d.state.postHits)){
    for(const hit of d.state.postHits.slice(0,12)){
      if(!Array.isArray(hit)||hit.length!==3||!Number.isInteger(hit[0])||hit[0]<0||hit[0]>=72||
         !finite(hit[1])||!finite(hit[2])||Math.abs(hit[1])>1.01||Math.abs(hit[2])>1.01)continue;
      const len=Math.hypot(hit[1],hit[2]);
      if(len<.5||len>1.1||room.brokenPosts.has(hit[0]))continue;
      room.brokenPosts.set(hit[0],[hit[0],Math.round(hit[1]/len*1000)/1000,Math.round(hit[2]/len*1000)/1000]);
    }
  }
  reconcile(room,now);
  // Jeden wniosek na numer rideRev; serwer rozstrzyga wyścig o miejsce.
  if (s.rideRev>p.rideRev) {
    p.rideRev=s.rideRev; p.ride=null;p.rideSeat=null;
    const target=typeof d.state.ride==='string'?room.players.get(d.state.ride):null;
    const seat=d.state.rideSeat;
    if (canRide(room,p,target,seat,now)) {p.ride=target.id;p.rideSeat=seat;}
  }
}
wss.on('connection',ws=>{
  ws.id=crypto.randomUUID(); ws.alive=true; ws.room=null;
  ws.on('pong',()=>{ws.alive=true;});
  ws.on('error',()=>{detach(ws);ws.terminate();});
  ws.on('close',()=>detach(ws));
  ws.on('message',raw=>{
    let d; try {d=JSON.parse(raw.toString());} catch (_) {return;}
    if (!d || typeof d!=='object') return;
    if (d.action==='state') {if(d.protocol===PROTOCOL)updateState(ws,d,Date.now());return;}
    const reply=(result,error)=>send(ws,{req:d.req,result,error});
    if (d.protocol!==PROTOCOL) return reply(null,'Nieaktualna wersja gry. Wgraj oba pliki REALLY V18 i odśwież (Ctrl+F5).');
    if(d.action==='list'){
      for(const r of rooms.values())prune(r,Date.now());
      return reply([...rooms.values()].filter(r=>r.public&&[...r.players.values()].some(p=>p.ws)).map(publicInfo));
    }
    if(d.action==='resume'){
      const room=rooms.get(String(d.code||'').trim().toUpperCase());
      if(room)prune(room,Date.now());
      const p=room&&typeof d.token==='string'&&d.token.length===48?[...room.players.values()].find(p=>p.token===d.token):null;
      if(!p||!rooms.has(room.code))return reply(null,'Sesja wygasła. Dołącz ponownie.');
      if(ws.room&&!(ws.room===room&&ws.id===p.id))leave(ws);
      // Jeśli stary transport jeszcze nie zauważył awarii, odłącz go przed przejęciem sesji.
      if(p.ws&&p.ws!==ws){const old=p.ws;old.room=null;old.terminate();}
      releaseSeats(room,p);
      ws.id=p.id;ws.room=room;p.ws=ws;p.disconnectedAt=null;p.state=null;p.echo=null;p.lastStateAt=0;
      return reply(receipt(room,p));
    }
    if (d.action==='create'||d.action==='join') {
      let r;
      if (d.action==='join') {
        r=rooms.get(String(d.code||'').trim().toUpperCase());
        if(r)prune(r,Date.now());
        if (!r||!rooms.has(r.code)) return reply(null,'Nie znaleziono pokoju');
        if (r.players.size>=r.limit && ws.room!==r) return reply(null,'Pokój pełny');
      }
      if (ws.room && ws.room===r) return reply(null,'Jesteś już w tym pokoju');
      leave(ws);
      if (d.action==='create') {
        let code;
        do {code=crypto.randomBytes(3).toString('hex').toUpperCase();} while (rooms.has(code));
        r={code,map:[0,1,2,3,4,5].includes(d.map)?d.map:0,limit:d.limit===30?30:8,public:d.public===true,players:new Map(),tick:0,brokenPosts:new Map()};
        rooms.set(code,r);
      }
      let slot=1;
      const used=new Set([...r.players.values()].map(p=>p.slot));
      while (used.has(slot)) slot++;
      const nick=String(d.nick||'Player').replace(/[\x00-\x1f\x7f]/g,'').trim().slice(0,20)||'Player';
      // Nowa sesja ma osobny, prywatny token; ID widoczne na mapie nie wystarcza do wznowienia.
      ws.id=crypto.randomUUID();
      const p={ws,id:ws.id,token:crypto.randomBytes(24).toString('hex'),slot,nick,state:null,ride:null,rideSeat:null,rideRev:-1,seq:-1,lastStateAt:0,echo:null,disconnectedAt:null};
      r.players.set(ws.id,p);
      ws.room=r;
      return reply(receipt(r,p));
    }
    if (d.action==='leave') {leave(ws);return reply({});}
    return reply(null,'Nieznana operacja');
  });
});
const ticker=setInterval(()=>{
  const now=Date.now();
  for (const room of rooms.values()) {
    prune(room,now);
    if(!room.players.size)continue;
    reconcile(room,now);
    const tick=++room.tick;
    const active=[...room.players.values()].filter(p=>p.ws);
    const players=active.filter(p=>p.state&&now-p.state.t<=5000).map(p=>({...p.state,ride:p.ride,rideSeat:p.rideSeat}));
    for (const p of active) {
      send(p.ws,{kind:'snapshot',code:room.code,tick,serverTime:now,count:active.length,
        players:players.filter(s=>s.id!==p.id),ride:p.ride,rideSeat:p.rideSeat,rideRev:p.rideRev,echo:p.echo,brokenPosts:[...room.brokenPosts.values()]},true);
    }
  }
},TICK);
const heartbeat=setInterval(()=>{
  for (const ws of wss.clients) {
    if (!ws.alive) {ws.terminate();continue;}
    ws.alive=false; ws.ping();
  }
},15000);
wss.on('close',()=>{clearInterval(ticker);clearInterval(heartbeat);});
server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('REALLY V18 – serwer gotowy'));
