import http from "node:http";
import { WebSocketServer, WebSocket } from "ws";
import { randomBytes, randomUUID } from "node:crypto";
import { Chess } from "chess.js";

const PORT = Number(process.env.PORT || 3001);
const rooms = new Map();
const waiting = [];
const clients = new Map();
const publicRooms = new Map();
const START_TIME = 10 * 60 * 1000;
const INCREMENT = 5000;

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json", "access-control-allow-origin": "*" });
    return res.end(JSON.stringify({ ok: true, service: "nexus-chess", rooms: rooms.size, online: clients.size }));
  }
  res.writeHead(200, { "content-type": "text/plain" });
  res.end("NEXUS CHESS realtime server");
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

function send(ws, type, data = {}) {
  if (ws?.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ type, ...data }));
}
function broadcast(room, type, data = {}) {
  for (const player of Object.values(room.players)) send(player?.ws, type, data);
}
function snapshot(room) {
  const now = Date.now();
  const clocks = { ...room.clocks };
  if (room.started && !room.game.isGameOver()) {
    const elapsed = now - room.turnStartedAt;
    clocks[room.game.turn()] = Math.max(0, clocks[room.game.turn()] - elapsed);
  }
  return {
    roomId: room.id, fen: room.game.fen(), pgn: room.game.pgn(),
    turn: room.game.turn(), players: Object.fromEntries(Object.entries(room.players).map(([c,p]) => [c, { name:p.name, connected:!!p.ws && p.ws.readyState === WebSocket.OPEN }])),
    clocks, started: room.started, status: room.status, result: room.result,
    history: room.game.history({ verbose: true }).map(m => ({ san:m.san, from:m.from, to:m.to, color:m.color }))
  };
}
function update(room) { broadcast(room, "state", { state: snapshot(room) }); }
function makeRoom(a, b, id = randomBytes(3).toString("hex").toUpperCase()) {
  const room = {
    id, game: new Chess(), players: { w: a, b }, clocks: { w: START_TIME, b: START_TIME },
    started: true, status: "playing", result: null, turnStartedAt: Date.now(), disconnectTimers: {}
  };
  a.color = "w"; b.color = "b"; a.roomId = id; b.roomId = id;
  rooms.set(id, room); publicRooms.set(id, room);
  send(a.ws, "matched", { color:"w", roomId:id, opponent:b.name, state:snapshot(room) });
  send(b.ws, "matched", { color:"b", roomId:id, opponent:a.name, state:snapshot(room) });
  room.interval = setInterval(() => tick(room), 1000);
  return room;
}
function leaveQueue(client) {
  const i = waiting.indexOf(client);
  if (i >= 0) waiting.splice(i, 1);
}
function end(room, status, result) {
  room.status = status; room.result = result; room.started = false;
  if (room.interval) clearInterval(room.interval);
  update(room);
}
function finishIfNeeded(room) {
  if (room.game.isCheckmate()) end(room, "checkmate", room.game.turn() === "w" ? "0-1" : "1-0");
  else if (room.game.isDraw()) end(room, "draw", "1/2-1/2");
  else if (room.game.isStalemate()) end(room, "stalemate", "1/2-1/2");
  else if (room.game.isThreefoldRepetition()) end(room, "draw", "1/2-1/2");
  else if (room.game.isInsufficientMaterial()) end(room, "draw", "1/2-1/2");
}
function tick(room) {
  if (!room.started || room.status !== "playing") return;
  const color = room.game.turn();
  if (Date.now() - room.turnStartedAt >= room.clocks[color]) {
    room.clocks[color] = 0;
    end(room, "timeout", color === "w" ? "0-1" : "1-0");
  } else update(room);
}
function joinRoom(client, code) {
  const room = rooms.get(String(code || "").toUpperCase());
  if (!room || room.status !== "waiting" || room.players.w) return send(client.ws, "error", { message:"Sala não encontrada ou já está cheia." });
  room.players.w = client; room.players.b = null;
  room.status = "waiting";
  send(client.ws, "room-created", { roomId:room.id, color:"w" });
  send(client.ws, "state", { state:snapshot(room) });
}
function createPrivate(client) {
  const id = randomBytes(3).toString("hex").toUpperCase();
  const room = { id, game:new Chess(), players:{ w:client, b:null }, clocks:{w:START_TIME,b:START_TIME}, started:false, status:"waiting", result:null, turnStartedAt:0 };
  client.color = "w"; client.roomId = id; rooms.set(id, room);
  send(client.ws, "room-created", { roomId:id, color:"w" });
}
function handle(client, msg) {
  switch (msg.type) {
    case "hello": client.name = String(msg.name || "Jogador").slice(0,20); send(client.ws,"hello",{id:client.id}); break;
    case "find-match": {
      leaveQueue(client);
      const opponent = waiting.find(p => p.ws?.readyState === WebSocket.OPEN && !p.roomId);
      if (opponent) { leaveQueue(opponent); makeRoom(opponent, client); }
      else { waiting.push(client); send(client.ws,"searching"); }
      break;
    }
    case "cancel-search": leaveQueue(client); send(client.ws,"search-cancelled"); break;
    case "create-room": createPrivate(client); break;
    case "join-room": {
      const room = rooms.get(String(msg.roomId || "").toUpperCase());
      if (!room || room.status !== "waiting" || room.players.b) return send(client.ws,"error",{message:"Código inválido ou sala cheia."});
      room.players.b=client; client.color="b"; client.roomId=room.id; room.started=true; room.status="playing"; room.turnStartedAt=Date.now();
      send(room.players.w.ws,"matched",{color:"w",roomId:room.id,opponent:client.name,state:snapshot(room)});
      send(room.players.b.ws,"matched",{color:"b",roomId:room.id,opponent:room.players.w.name,state:snapshot(room)});
      room.interval=setInterval(()=>tick(room),1000); update(room); break;
    }
    case "move": {
      const room=rooms.get(client.roomId);
      if (!room || !room.started || room.status!=="playing") return;
      if (client.color !== room.game.turn()) return send(client.ws,"error",{message:"Não é sua vez."});
      try {
        const move=room.game.move({from:msg.from,to:msg.to,promotion:msg.promotion || "q"});
        room.clocks[move.color]=Math.max(0,room.clocks[move.color]-(Date.now()-room.turnStartedAt))+INCREMENT;
        room.turnStartedAt=Date.now(); broadcast(room,"move-made",{move:{san:move.san,from:move.from,to:move.to,color:move.color}});
        finishIfNeeded(room); if(room.status==="playing") update(room);
      } catch { send(client.ws,"error",{message:"Movimento ilegal."}); }
      break;
    }
    case "resign": { const r=rooms.get(client.roomId); if(r?.status==="playing") end(r,"resigned",client.color==="w"?"0-1":"1-0"); break; }
    case "offer-draw": { const r=rooms.get(client.roomId); if(r?.status==="playing") broadcast(r,"draw-offer",{from:client.color}); break; }
    case "accept-draw": { const r=rooms.get(client.roomId); if(r?.status==="playing") end(r,"draw","1/2-1/2"); break; }
    case "decline-draw": { const r=rooms.get(client.roomId); if(r) broadcast(r,"draw-declined"); break; }
    case "sync": { const r=rooms.get(client.roomId); if(r) send(client.ws,"state",{state:snapshot(r)}); break; }
  }
}
wss.on("connection", ws => {
  const client={id:randomUUID(),ws,name:"Jogador",color:null,roomId:null};
  clients.set(client.id,client);
  ws.on("message", raw => {
    try { const msg=JSON.parse(raw.toString()); if(msg && typeof msg.type==="string") handle(client,msg); }
    catch { send(ws,"error",{message:"Mensagem inválida."}); }
  });
  ws.on("close",()=>{
    clients.delete(client.id); leaveQueue(client);
    const room=rooms.get(client.roomId);
    if(room?.status==="playing") {
      const color=client.color; if(room.players[color]) room.players[color].ws=null;
      broadcast(room,"opponent-disconnected",{color});
      room.disconnectTimers[color]=setTimeout(()=>{ if(room.status==="playing") end(room,"disconnect",color==="w"?"0-1":"1-0"); },60000);
    } else if(room?.status==="waiting" && room.players.w===client) rooms.delete(room.id);
  });
});
server.listen(PORT,"0.0.0.0",()=>console.log("NEXUS CHESS listening on "+PORT));