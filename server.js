const http=require("http"),fs=require("fs"),path=require("path"),os=require("os"),{WebSocketServer}=require("ws");
const PORT=process.env.PORT||3000,rooms=new Map();
const server=http.createServer((req,res)=>{
  const url=req.url.split("?")[0];
  if(url!=="/"&&url!=="/index.html"){res.writeHead(404);return res.end()}
  res.writeHead(200,{"content-type":"text/html; charset=utf-8"});
  fs.createReadStream(path.join(__dirname,"index.html")).pipe(res);
});
const wss=new WebSocketServer({server,maxPayload:16*1024});
const send=(ws,m)=>{if(ws&&ws.readyState===1)ws.send(JSON.stringify(m))};
wss.on("connection",ws=>{
  let code=null,id=null;
  ws.alive=true;ws.on("pong",()=>ws.alive=true);ws.on("error",()=>{});
  ws.on("message",raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m)return;
    if(!code){
      if(!/^\d{4}$/.test(m.join))return ws.close();
      let r=rooms.get(m.join);
      if(m.host){if(r)return ws.close();r={h:ws,g:new Map(),next:1};rooms.set(m.join,r);id=0}
      else{if(!r||r.g.size>=1)return ws.close();id=r.next++;r.g.set(id,ws);send(r.h,{type:"peer"})}
      code=m.join;return send(ws,{type:"ok",id});
    }
    const r=rooms.get(code);if(!r||!m.data)return;
    const out={type:"data",id,data:m.data};
    if(id===0)r.g.forEach(g=>send(g,out));else send(r.h,out);
  });
  ws.on("close",()=>{
    const r=code&&rooms.get(code);if(!r)return;
    if(id===0){rooms.delete(code);r.g.forEach(g=>g.close())}
    else{r.g.delete(id);send(r.h,{type:"left",id})}
  });
});
setInterval(()=>wss.clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}),25000);
server.listen(PORT,()=>{
  console.log("http://localhost:"+PORT);
  Object.values(os.networkInterfaces()).flat().filter(i=>i.family==="IPv4"&&!i.internal).forEach(i=>console.log("http://"+i.address+":"+PORT));
});
