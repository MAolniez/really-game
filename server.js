'use strict';
// REALLY V19.4.4 – synchronizacja 25 Hz, rezerwacja sesji i powrót po rozłączeniu.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const rooms = new Map();
const PROTOCOL = 18, GAME_BUILD = "19.4.4-multiplayer-weather", TICK = 40, SESSION_TTL = 45000;
const server = http.createServer((req, res) => {
  const url = (req.url || '').split('?')[0];
  if (url === '/health') {
    res.setHeader('Content-Type','application/json; charset=utf-8');
    res.setHeader('Cache-Control','no-store');
    res.setHeader('Access-Control-Allow-Origin','*');
    return res.end(JSON.stringify({version:'V19.4.4',protocol:PROTOCOL,build:GAME_BUILD,audiModel:fs.existsSync(path.join(__dirname,'Audi_RS5_Avant.glb'))}));
  }
  if (url === '/Audi_RS5_Avant.glb') {
    const file=path.join(__dirname,'Audi_RS5_Avant.glb');
    fs.stat(file,(error,stat)=>{
      if(error||!stat.isFile()){res.writeHead(404,{'Content-Type':'text/plain; charset=utf-8'});return res.end('Brak pliku Audi_RS5_Avant.glb w repozytorium.');}
      res.setHeader('Content-Type','model/gltf-binary');
      res.setHeader('Content-Length',stat.size);
      res.setHeader('Cache-Control','public, max-age=86400');
      if(req.method==='HEAD')return res.end();
      const stream=fs.createReadStream(file);
      stream.on('error',()=>{if(!res.headersSent)res.writeHead(500);res.end();});
      stream.pipe(res);
    });
    return;
  }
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
  if (!ws || ws.readyState !== 1 || (snapshot && ws.bufferedAmount > 64000)) return false;
  try { ws.send(JSON.stringify(data)); return true; } catch (_) { ws.terminate();return false; }
}
function releaseSeats(room,p) {
  p.ride=null;p.rideSeat=null;
  for(const other of room.players.values())if(other.ride===p.id){other.ride=null;other.rideSeat=null;}
}
function drop(room,p) {
  releaseSeats(room,p);
  room.players.delete(p.id);room.stageResults?.delete(p.id);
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
 advanceRoomWeather(room,Date.now());ensureEnvOwner(room);
 return {protocol:PROTOCOL,build:GAME_BUILD,code:room.code,map:room.map,id:p.id,slot:p.slot,token:p.token,limit:room.limit,lastSeq:p.seq,rideRev:p.rideRev,environment:room.environment,envOwner:room.envOwner,envRevision:room.envRevision,plowEpoch:room.plowEpoch};
}
function cleanLook(a){
 a=a&&typeof a==='object'?a:{};
 const hex=v=>typeof v==='string'&&/^#[0-9a-f]{6}$/i.test(v)?v.toLowerCase():null;
 return {paint:hex(a.paint),outfit:hex(a.outfit),pants:hex(a.pants)||"#172b46",helmetColor:hex(a.helmetColor)||'#f0f0f0',helmet:['none','open','full'].includes(a.helmet)?a.helmet:'none',finish:['original','matte','gloss'].includes(a.finish)?a.finish:'original'};
}
function cleanSledPose(s,max=1500){
  if(s.sled!==true)return null;
  const a=s.sledPose;
  if(vec(a,6,max)&&Math.hypot(a[0]-s.car[0],a[1]-s.car[1],a[2]-s.car[2])<=9){
    return [a[0],a[1],a[2],Math.atan2(Math.sin(a[3]),Math.cos(a[3])),clamp(a[4],-1.2,1.2),clamp(a[5],-1.2,1.2)];
  }
  const rear=VEHICLE_REAR[s.vehicle]+2.6;
  return [s.car[0]+Math.sin(s.car[3])*rear,s.car[1],s.car[2]+Math.cos(s.car[3])*rear,s.car[3],0,0];
}
function cleanSled2Pose(s,max=1500){
 if(s.sled!==true||s.sled2!==true)return null;
 const first=cleanSledPose(s,max),a=s.sled2Pose;
 if(vec(a,6,max)&&Math.hypot(a[0]-first[0],a[1]-first[1],a[2]-first[2])<=5.2){
  return [a[0],a[1],a[2],Math.atan2(Math.sin(a[3]),Math.cos(a[3])),clamp(a[4],-1.2,1.2),clamp(a[5],-1.2,1.2)];
 }
 return [first[0]+Math.sin(first[3])*3.52,first[1],first[2]+Math.cos(first[3])*3.52,first[3],0,0];
}
function cleanDrivePlus(v){
 v=v&&typeof v==='object'?v:{};
 return {wipers:[0,1,2].includes(v.wipers)?v.wipers:0,wiperSweep:finite(v.wiperSweep)?clamp(v.wiperSweep,0,1):0,lights:[0,1,2].includes(v.lights)?v.lights:0,indicator:[-1,0,1].includes(v.indicator)?v.indicator:0,hazard:v.hazard===true,brake:v.brake===true,reverse:v.reverse===true,dirt:finite(v.dirt)?clamp(v.dirt,0,1):0,horn:Number.isInteger(v.horn)&&v.horn>=0&&v.horn<1000000?v.horn:0};
}
const WEATHER_SNOW_MAX=.30;
function rainPuddleAdvance(seconds,level,fade,weather,dt){
 if(weather==='rain'){
  const active=Math.max(0,dt-Math.max(0,300-seconds));return {rainSeconds:Math.min(300,seconds+dt),puddleLevel:Math.min(1,level+active/10)};
 }
 const nextFade=Math.max(0,fade-dt/120);
 return {rainSeconds:0,puddleLevel:fade>1e-8?level*nextFade/fade:0};
}
function weatherSnowAdvance(depth,seconds,snowFade,rainFade,weather,dt){
 const snow=weather==='snow',rain=weather==='rain',previousFade=snowFade;
 if(snow){
  seconds=Math.min(300,seconds+dt);snowFade=1;
  if(seconds>=120){
   const target=.012+(WEATHER_SNOW_MAX-.012)*Math.min(1,(seconds-120)/180);
   depth=Math.max(depth,target);
  }
 }else{
  seconds=0;snowFade=Math.max(0,snowFade-dt/120);
  depth=previousFade>0?depth*snowFade/previousFade:0;
 }
 rainFade=rain?1:Math.max(0,rainFade-dt/120);
 if(snowFade<1e-8){snowFade=0;if(!snow)depth=0;}
 if(rainFade<1e-8)rainFade=0;
 return {snowDepth:depth,snowSeconds:seconds,snowFade,rainFade};
}
function advanceRoomWeather(room,now){
 const dt=Math.max(0,(now-room.environmentAt)/1000);
 room.environmentAt=Math.max(now,room.environmentAt);
 const e=room.environment;
 const next=weatherSnowAdvance(e.snowDepth,e.snowSeconds,e.snowFade,e.rainFade,e.weather,dt);
 const wet=rainPuddleAdvance(e.rainSeconds,e.puddleLevel,e.rainFade,e.weather,dt);
 Object.assign(e,next,wet);
 if(e.snowDepth<.008&&room.plowed.length){
  room.plowed=[];room.plowEpoch++;room.plowSeq=0;
  for(const p of room.players.values()){p.plowSent=0;p.plowLast=null;}
 }
}
function changeRoomWeather(room,time,weather,now){
 if(!['day','sunset','night'].includes(time)||!['clear','rain','fog','snow'].includes(weather))return false;
 advanceRoomWeather(room,now);
 Object.assign(room.environment,{time,weather});room.envRevision++;
 advanceRoomWeather(room,now);
 return true;
}
function ensureEnvOwner(room){
 if(!room.players.has(room.envOwner)){
  room.envOwner=[...room.players.values()].find(p=>p.ws)?.id??[...room.players.keys()][0]??null;
 }
}
function stateOf(d, p, now) {
  const s = d.state,max=p.ws?.room?.map===9?2600:p.ws?.room?.map===8?3600:p.ws?.room?.map===7?2800:1500;
  if (!s || !safeInt(d.seq) || !finite(d.sentAt) || !safeInt(s.reset) || !safeInt(s.rideRev) ||
      !vec(s.car,7,max) || !vec(s.person,4,max) || !vec(s.wheelY,4,10) || !vec(s.walk,4,Math.PI) ||
      !Number.isInteger(s.vehicle)||s.vehicle<0||s.vehicle>=VEHICLE_REAR.length || ![0,1,2,3,4,5,6,7].includes(s.skin) ||
      !finite(s.speed) || !finite(s.steer) || !finite(s.hoodAngle)) return null;
  return { id:p.id, slot:p.slot, nick:p.nick, seq:d.seq, t:now,
    car:s.car, person:s.person, wheelY:s.wheelY, walk:s.walk,
    vehicle:s.vehicle, skin:s.skin, look:cleanLook(s.look),drivePlus:cleanDrivePlus(s.drivePlus), sled:s.sled===true, sledPose:cleanSledPose(s,max),sled2:s.sled===true&&s.sled2===true,sled2Pose:cleanSled2Pose(s,max), inCar:s.inCar === true, speed:clamp(s.speed,-20,60),
    gear:Number.isInteger(s.gear)&&s.gear>=-1&&s.gear<=6?s.gear:0,
    shiftFrom:Number.isInteger(s.shiftFrom)&&s.shiftFrom>=-1&&s.shiftFrom<=6?s.shiftFrom:0,
    shiftId:safeInt(s.shiftId)?s.shiftId:0,shiftPhase:finite(s.shiftPhase)?clamp(s.shiftPhase,0,1):1,
    handbrake:finite(s.handbrake)?clamp(s.handbrake,0,1):0,rpm:finite(s.rpm)?clamp(s.rpm,0,9000):0,engineRunning:s.engineRunning!==false,
    steer:clamp(s.steer,-.7,.7), plow:s.vehicle===1&&s.plow===true, hood:s.hood === true, hoodAngle:clamp(s.hoodAngle,-1.2,0),
    reset:s.reset, rideRev:s.rideRev, ride:null,rideSeat:null };
}
const VEHICLE_REAR=[1.96,2.18,1.85,2.14,2.4,2.4,2.42,2.42,1.98,2.16,2.38,2.57,2.37,1.94,1.82,1.96,2.02,2.35,2.41,1.91,2.14,2.21,1.97,2.45,1.79,2.37,1.89,2.04,2.47];
function seatAllowed(s,seat){
  if(!s)return false;
  if(seat===4)return s.sled===true&&s.sled2===true;
  if(seat===3)return s.sled===true;
  if(s.vehicle===2)return seat===1;
  return (s.vehicle===9||(s.vehicle>=13&&s.vehicle<VEHICLE_REAR.length))?seat===0:[0,3,4,5,6,7,8,10,11,12].includes(s.vehicle)&&[0,1,2].includes(seat);
}
function canRide(room,p,target,seat,now) {
  const s=p.state, q=target?.state;
  if (!p.ws || !target?.ws || !s || !q || p===target || s.inCar || !q.inCar || !seatAllowed(q,seat) ||
      now-q.t>2000 || Math.abs(q.speed)>=1.5) return false;
  const base=seat===4?q.sled2Pose:seat===3?q.sledPose:q.car;
  if(!base)return false;
  const dx=s.person[0]-base[0], dz=s.person[2]-base[2], yaw=base[3];
  const x=dx*Math.cos(yaw)-dz*Math.sin(yaw), z=dx*Math.sin(yaw)+dz*Math.cos(yaw);
  if(Math.abs(s.person[1]-base[1])>1.8)return false;
  if(seat===3||seat===4){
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
  if(s.plow&&s.inCar&&s.speed>.2&&room.environment.snowDepth>=.008){
    const yaw=s.car[3],x=s.car[0]-3*Math.sin(yaw),z=s.car[2]-3*Math.cos(yaw);
    if(!p.plowLast||Math.hypot(x-p.plowLast[0],z-p.plowLast[1])>=.45){
      p.plowLast=[x,z];room.plowed.push([++room.plowSeq,x,z,yaw,room.environment.snowDepth]);if(room.plowed.length>1000)room.plowed.shift();
    }
  }else p.plowLast=null;
  p.seq=d.seq; p.lastStateAt=now; p.echo=d.sentAt; p.state=s;
  // Ignore weather values in every player-state packet. Only the authenticated host action may change weather.
  // Wynik z klienta: sprawdzamy format, zakres i kolejność międzyczasów.
  // Nie jest to serwerowy system pomiaru ani ochrona przed modyfikacją klienta.
  const r=d.state.stageResult;
  if((room.map===6||room.map===7||room.map===8||room.map===9)&&r&&safeInt(r.elapsed)&&r.elapsed>1000&&r.elapsed<=7200000&&
     [0,10000].includes(r.penalty)&&Array.isArray(r.splits)&&r.splits.length===3&&
     r.splits.every((v,i)=>safeInt(v)&&v>0&&v<r.elapsed&&(!i||v>r.splits[i-1]))){
    const total=r.elapsed+r.penalty,old=room.stageResults.get(p.id);
    if(!old||total<old.total)room.stageResults.set(p.id,{id:p.id,nick:p.nick,total,elapsed:r.elapsed,penalty:r.penalty});
  }
  if((room.map===3||room.map===6||room.map===7||room.map===8||room.map===9)&&s.inCar&&Array.isArray(d.state.postHits)){
    for(const hit of d.state.postHits.slice(0,12)){
      if(!Array.isArray(hit)||hit.length!==3||!Number.isInteger(hit[0])||hit[0]<0||hit[0]>=(room.map===9?120:room.map===8?180:room.map===7?144:72)||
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
    if (d.action==='state') {if(d.protocol===PROTOCOL&&d.build===GAME_BUILD)updateState(ws,d,Date.now());return;}
    const reply=(result,error)=>send(ws,{req:d.req,result,error});
    if (d.protocol!==PROTOCOL||d.build!==GAME_BUILD) return reply(null,'Nieaktualna wersja gry. Wgraj oba pliki REALLY V19.4.4 i odśwież (Ctrl+F5) na obu komputerach.');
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
      ws.id=p.id;ws.room=room;p.ws=ws;p.disconnectedAt=null;p.state=null;p.echo=null;p.lastStateAt=0;p.plowSent=0;p.plowLast=null;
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
        r={code,map:[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16].includes(d.map)?d.map:0,limit:d.limit===30?30:8,public:d.public===true,players:new Map(),tick:0,brokenPosts:new Map(),stageResults:new Map(),environment:{time:"day",weather:"clear",snowDepth:0,snowSeconds:0,snowFade:0,rainFade:0,rainSeconds:0,puddleLevel:0},envOwner:null,envRevision:0,plowEpoch:0,plowSeq:0,plowed:[],environmentAt:Date.now()};
        rooms.set(code,r);
      }
      let slot=1;
      const used=new Set([...r.players.values()].map(p=>p.slot));
      while (used.has(slot)) slot++;
      const nick=String(d.nick||'Player').replace(/[\x00-\x1f\x7f]/g,'').trim().slice(0,20)||'Player';
      // Nowa sesja ma osobny, prywatny token; ID widoczne na mapie nie wystarcza do wznowienia.
      ws.id=crypto.randomUUID();
      const p={ws,id:ws.id,token:crypto.randomBytes(24).toString('hex'),slot,nick,state:null,ride:null,rideSeat:null,rideRev:-1,seq:-1,lastStateAt:0,echo:null,disconnectedAt:null,plowSent:0,plowLast:null};
      r.players.set(ws.id,p);
      if(!r.envOwner)r.envOwner=p.id;
      ws.room=r;
      return reply(receipt(r,p));
    }
    if(d.action==='environment'){
      const room=ws.room,p=room?.players.get(ws.id);
      if(!p||p.ws!==ws)return reply(null,'Nie jesteś w pokoju.');
      ensureEnvOwner(room);
      if(room.envOwner!==p.id)return reply(null,'Tylko host może zmieniać pogodę.');
      if(!changeRoomWeather(room,d.time,d.weather,Date.now()))return reply(null,'Nieprawidłowa pogoda lub pora dnia.');
      return reply({ok:true,environment:room.environment,envOwner:room.envOwner,envRevision:room.envRevision});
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
    ensureEnvOwner(room);advanceRoomWeather(room,now);
    const players=active.filter(p=>p.state&&now-p.state.t<=5000).map(p=>({...p.state,ride:p.ride,rideSeat:p.rideSeat}));
    for (const p of active) {
      // WebSocket preserves message order. Only advance the cursor if this snapshot was queued.
      const plowed=room.plowSeq>p.plowSent?room.plowed.filter(a=>a[0]>p.plowSent).slice(0,128):[];
      if(send(p.ws,{kind:'snapshot',code:room.code,tick,serverTime:now,count:active.length,
        environment:room.environment,envRevision:room.envRevision,plowEpoch:room.plowEpoch,plowed,envOwner:room.envOwner,players:players.filter(s=>s.id!==p.id),ride:p.ride,rideSeat:p.rideSeat,rideRev:p.rideRev,echo:p.echo,brokenPosts:[...room.brokenPosts.values()],stageResults:[...room.stageResults.values()].sort((a,b)=>a.total-b.total).slice(0,30)},true)&&plowed.length)p.plowSent=plowed[plowed.length-1][0];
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
server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('REALLY V19.4.4 – serwer gotowy'));
