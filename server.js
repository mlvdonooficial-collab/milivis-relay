// Relay do MILIVIS ARCANE.
// O anfitriao abre uma sala com um codigo (MILIVS-XXXXX); os convidados entram pelo codigo.
// O servidor so repassa pacotes: anfitriao <-> convidados (estrela). Nao guarda nada.
//
// Protocolo (WebSocket):
//  texto JSON  cliente -> servidor: {"t":"host","code":"MILIVS-XXXXX"} | {"t":"join","code":"MILIVS-XXXXX"}
//  texto JSON  servidor -> cliente: {"t":"hosted"} | {"t":"joined","id":N} | {"t":"err","m":"..."} | {"t":"closed"}
//  texto JSON  servidor -> anfitriao: {"t":"peer+","id":N} | {"t":"peer-","id":N}
//  binario     convidado -> servidor: <payload>             (vai para o anfitriao)
//  binario     servidor -> anfitriao: <from int32 LE><payload>
//  binario     anfitriao -> servidor: <alvo int32 LE><payload>  (alvo 0 = todos, >0 = um, <0 = todos menos um)
//  binario     servidor -> convidado: <payload>
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const MAX_CLIENTS = 9;           // anfitriao + 9 = 10 jogadores
const MAX_MSG = 512 * 1024;
const CODE_RE = /^MILIVS-[23456789ABCDEFGHJKLMNPQRSTUVWXYZ]{5}$/;

const rooms = new Map();         // code -> { host: ws, clients: Map(id -> ws), next: 2 }

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("MILIVIS ARCANE relay: " + rooms.size + " sala(s)\n");
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

function sendJson(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function closeRoom(code, why) {
  const room = rooms.get(code);
  if (!room) return;
  rooms.delete(code);
  for (const c of room.clients.values()) {
    sendJson(c, { t: "closed", m: why || "O anfitriao saiu." });
    c.close();
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.role = null;
  ws.code = null;
  ws.pid = 0;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (data, isBinary) => {
    ws.isAlive = true;
    if (!isBinary) {
      let msg;
      try { msg = JSON.parse(data.toString()); } catch (e) { return; }
      if (ws.role === "host" && msg.t === "kick") {
        const room = rooms.get(ws.code);
        const c = room && room.clients.get(Number(msg.id));
        if (c) c.close();
        return;
      }
      if (ws.role) return;
      const code = String(msg.code || "").toUpperCase();
      if (!CODE_RE.test(code)) { sendJson(ws, { t: "err", m: "Codigo invalido." }); return; }
      if (msg.t === "host") {
        if (rooms.has(code)) { sendJson(ws, { t: "err", m: "Codigo em uso." }); return; }
        rooms.set(code, { host: ws, clients: new Map(), next: 2 });
        ws.role = "host"; ws.code = code; ws.pid = 1;
        sendJson(ws, { t: "hosted" });
      } else if (msg.t === "join") {
        const room = rooms.get(code);
        if (!room) { sendJson(ws, { t: "err", m: "Sala nao encontrada." }); return; }
        if (room.clients.size >= MAX_CLIENTS) { sendJson(ws, { t: "err", m: "Sala cheia." }); return; }
        const id = room.next++;
        room.clients.set(id, ws);
        ws.role = "client"; ws.code = code; ws.pid = id;
        sendJson(ws, { t: "joined", id });
        sendJson(room.host, { t: "peer+", id });
      }
      return;
    }
    // binario
    if (!ws.role) return;
    const room = rooms.get(ws.code);
    if (!room) return;
    const buf = Buffer.isBuffer(data) ? data : Buffer.concat(data);
    if (ws.role === "client") {
      const out = Buffer.allocUnsafe(4 + buf.length);
      out.writeInt32LE(ws.pid, 0);
      buf.copy(out, 4);
      if (room.host.readyState === 1) room.host.send(out, { binary: true });
    } else if (buf.length >= 4) {
      const target = buf.readInt32LE(0);
      const payload = buf.subarray(4);
      if (target > 0) {
        const c = room.clients.get(target);
        if (c && c.readyState === 1) c.send(payload, { binary: true });
      } else {
        for (const [id, c] of room.clients) {
          if (target < 0 && id === -target) continue;
          if (c.readyState === 1) c.send(payload, { binary: true });
        }
      }
    }
  });

  ws.on("close", () => {
    if (!ws.role) return;
    const room = rooms.get(ws.code);
    if (!room) return;
    if (ws.role === "host") {
      closeRoom(ws.code, "O anfitriao saiu.");
    } else if (room.clients.get(ws.pid) === ws) {
      room.clients.delete(ws.pid);
      sendJson(room.host, { t: "peer-", id: ws.pid });
    }
  });
  ws.on("error", () => {});
});

// derruba conexoes mortas (e mantem as vivas acordadas)
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  }
}, 20000);

server.listen(PORT, () => console.log("Relay MILIVIS na porta " + PORT));
