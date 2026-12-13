// =============================================================================
// MÁY CHỦ TRUNG GIAN "NHÀ CÓ LÒ GỐM"
// - Chủ phòng gửi {"op":"host"}  -> nhận mã phòng, ví dụ GOM-4821 (chủ phòng luôn là số 1)
// - Người vào gửi {"op":"join","code":"GOM-4821"} -> nhận số hiệu riêng
// - Dữ liệu game (gói nhị phân): 4 byte đầu = người nhận (chủ phòng: 0 = tất cả, -n = tất cả trừ n),
//   máy chủ thay 4 byte đầu bằng NGƯỜI GỬI rồi chuyển đi. Người vào chỉ nói chuyện với chủ phòng.
// =============================================================================
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 4;
const rooms = new Map(); // code -> { host, clients: Map<id, ws> }

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Nha Co Lo Gom relay OK - phong dang mo: " + rooms.size);
});
const wss = new WebSocketServer({ server, maxPayload: 32 * 1024 * 1024 });

function makeCode() {
  for (let i = 0; i < 1000; i++) {
    const c = "GOM-" + String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(c)) return c;
  }
  return "GOM-" + Date.now() % 100000;
}
function newId(room) {
  let id;
  do { id = 2 + Math.floor(Math.random() * 2000000000); } while (room.clients.has(id));
  return id;
}
function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function withSender(from, data) {
  const out = Buffer.from(data);
  out.writeInt32LE(from, 0);
  return out;
}

wss.on("connection", (ws) => {
  ws.room = null; ws.pid = 0; ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      let msg;
      try { msg = JSON.parse(data.toString()); } catch (e) { return; }
      if (msg.op === "ping") { sendJson(ws, { op: "pong" }); return; }
      if (msg.op === "host" && !ws.room) {
        const code = makeCode();
        rooms.set(code, { host: ws, clients: new Map() });
        ws.room = code; ws.pid = 1;
        sendJson(ws, { op: "hosted", code });
        console.log("Tao phong", code);
        return;
      }
      if (msg.op === "join" && !ws.room) {
        const code = String(msg.code || "").trim().toUpperCase();
        const key = rooms.has(code) ? code : "GOM-" + code;
        const room = rooms.get(key);
        if (!room) { sendJson(ws, { op: "error", msg: "Không tìm thấy phòng " + code + ". Kiểm tra lại mã phòng nhé." }); return; }
        if (room.clients.size >= MAX_PLAYERS - 1) { sendJson(ws, { op: "error", msg: "Phòng đã đủ người." }); return; }
        // dùng số hiệu máy khách tự sinh (Godot cần biết số hiệu của mình ngay từ đầu)
        let id = parseInt(msg.id, 10);
        if (!(id >= 2 && id <= 2147483647) || room.clients.has(id)) id = newId(room);
        room.clients.set(id, ws);
        ws.room = key; ws.pid = id;
        sendJson(ws, { op: "joined", id, code: ws.room });
        console.log("Vao phong", ws.room, id);
        sendJson(room.host, { op: "peer_join", id });
        return;
      }
      return;
    }
    // Gói dữ liệu game
    const room = rooms.get(ws.room);
    if (!room || data.length < 4) return;
    const target = data.readInt32LE(0);
    if (ws.pid === 1) {
      const out = withSender(1, data);
      if (target > 0) {
        const c = room.clients.get(target);
        if (c && c.readyState === 1) c.send(out);
      } else {
        for (const [id, c] of room.clients) {
          if (target < 0 && id === -target) continue;
          if (c.readyState === 1) c.send(out);
        }
      }
    } else {
      if (room.host.readyState === 1) room.host.send(withSender(ws.pid, data));
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.room);
    if (!room) return;
    if (ws.pid === 1) {
      for (const [, c] of room.clients) { sendJson(c, { op: "closed", msg: "Chủ phòng đã rời phòng." }); c.close(); }
      rooms.delete(ws.room);
      console.log("Dong phong", ws.room);
    } else {
      room.clients.delete(ws.pid);
      sendJson(room.host, { op: "peer_leave", id: ws.pid });
    }
  });
});

// Dọn kết nối chết
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  }
}, 30000);

server.listen(PORT, () => console.log("Relay dang chay o cong", PORT));
