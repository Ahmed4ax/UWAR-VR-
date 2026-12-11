const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const SOLUTION={who:'سلطان',why:'كان الصك المخفي في إطار الساعة يثبت أن البيت ليس له وحده. سلطان قال إنه ما دخل المجلس، لكنه عرف أن الساعة متوقفة على ٩:١٥، وبصمة الغبار على كمه، ومفتاح الدولاب معه.'};
const server=http.createServer((q,r)=>{r.writeHead(200,{'content-type':'text/html; charset=utf-8'});fs.createReadStream(path.join(__dirname,'public/index.html')).pipe(r)});
const rooms=new Map();
const wss=new WebSocketServer({server,maxPayload:64*1024});
const send=(ws,m)=>ws.readyState===1&&ws.send(JSON.stringify(m));
function state(room){
  const players=[...room.players.values()];
  const msg={type:'state',players:players.map(p=>({id:p.id,name:p.name,voted:!!p.vote})),found:[...room.found],result:room.result};
  players.forEach(p=>send(p,msg));
}
function tally(room){
  const p=[...room.players.values()];
  if(room.result||!p.length||!p.every(x=>x.vote))return;
  const c={};p.forEach(x=>c[x.vote]=(c[x.vote]||0)+1);
  const s=Object.entries(c).sort((a,b)=>b[1]-a[1]);
  if(s[1]&&s[0][1]===s[1][1]){p.forEach(x=>{x.vote=null;send(x,{type:'tie'})});return}
  const win=s[0][0]===SOLUTION.who;
  room.result={win,pick:s[0][0],text:win?SOLUTION.why:'اتهمتم الشخص الغلط. راجعوا الأدلة والإفادات.'};
}
wss.on('connection',ws=>{
  ws.id=Math.random().toString(36).slice(2,10);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m)return;
    if(m.type==='join'&&!ws.room){
      const code=String(m.code||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,8);
      if(!code)return;
      const room=rooms.get(code)||{players:new Map(),found:new Set(),result:null};
      if(room.players.size>=6)return send(ws,{type:'full'});
      rooms.set(code,room);
      ws.name=String(m.name||'محقق').slice(0,20);ws.room=room;ws.code=code;
      send(ws,{type:'joined',id:ws.id,peers:[...room.players.keys()]});
      room.players.set(ws.id,ws);return state(room);
    }
    const room=ws.room;if(!room)return;
    if(m.type==='signal'){const t=room.players.get(m.to);if(t)send(t,{type:'signal',from:ws.id,data:m.data});return}
    if(m.type==='found'&&Number.isInteger(m.i)&&m.i>=0&&m.i<5)room.found.add(m.i);
    if(m.type==='vote'&&!room.result){ws.vote=String(m.who);tally(room)}
    if(m.type==='reset'){room.result=null;room.found.clear();room.players.forEach(p=>p.vote=null)}
    state(room);
  });
  ws.on('close',()=>{const r=ws.room;if(!r)return;r.players.delete(ws.id);
    if(!r.players.size)return rooms.delete(ws.code);tally(r);state(r)});
});
server.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
