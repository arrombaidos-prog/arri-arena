// Block Dash 3D - servidor multiplayer (HTTP estatico + WebSocket)
// Uso: npm install && npm start  ->  http://localhost:3000
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 8;
const LOBBY_MS = 10000;      // tempo de espera da sala ate comecar a partida
const CLOSE_MARGIN = 1500;   // nao aceita entradas faltando menos que isso
const MAX_MATCH_MS = 5 * 60 * 1000;

// ---------- HTTP: serve o index.html ----------
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.ico': 'image/x-icon' };
const ROOT = __dirname;
const server = http.createServer((req, res) => {
  let p = decodeURIComponent((req.url || '/').split('?')[0]);
  if (p === '/' || p === '') p = '/index.html';
  const file = path.normalize(path.join(ROOT, p));
  if (!file.startsWith(ROOT) || /server\.js$|package(-lock)?\.json$/.test(file)) { res.writeHead(403); return res.end('Forbidden'); }
  let target = file;
  if (!fs.existsSync(target) && p === '/index.html') {
    const alt = path.join(ROOT, 'Index.html');
    if (fs.existsSync(alt)) target = alt;
  }
  fs.readFile(target, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(target)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

// ---------- Salas ----------
const rooms = new Set();
let roomSeq = 1;

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function broadcast(room, obj, except) {
  const s = JSON.stringify(obj);
  for (const p of room.players) if (p.ws !== except && p.ws.readyState === 1) p.ws.send(s);
}
function hostSlot(room) {
  return room.players.length ? Math.min(...room.players.map(p => p.slot)) : -1;
}
function findRoom() {
  const now = Date.now();
  for (const r of rooms) {
    if (r.startAt - now > CLOSE_MARGIN && r.players.length < MAX_PLAYERS) return r;
  }
  const r = { id: roomSeq++, seed: (Math.random() * 4294967296) >>> 0, startAt: now + LOBBY_MS, players: [], host: -1, created: now };
  rooms.add(r);
  return r;
}
function joinRoom(ws, skin) {
  leaveRoom(ws);
  const room = findRoom();
  const used = new Set(room.players.map(p => p.slot));
  let slot = 0;
  while (used.has(slot)) slot++;
  skin = skin === 'box' || skin === 'gold' ? skin : '';
  const player = { ws, slot, skin };
  room.players.push(player);
  ws.player = player;
  ws.room = room;
  room.host = hostSlot(room);
  send(ws, {
    t: 'room', me: slot, seed: room.seed, startAt: room.startAt, host: room.host,
    players: room.players.map(p => ({ slot: p.slot, skin: p.skin }))
  });
  broadcast(room, { t: 'pj', slot, skin }, ws);
}
function leaveRoom(ws) {
  const room = ws.room, player = ws.player;
  ws.room = null; ws.player = null;
  if (!room || !player) return;
  room.players = room.players.filter(p => p !== player);
  if (!room.players.length) { rooms.delete(room); return; }
  broadcast(room, { t: 'l', id: player.slot });
  const h = hostSlot(room);
  if (h !== room.host) { room.host = h; broadcast(room, { t: 'host', id: h }); }
}

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;
    ws.isAlive = true;

    if (m.t === 'ping') return send(ws, { t: 'pong', c: m.c, s: Date.now() });
    if (m.t === 'join') return joinRoom(ws, m.skin);
    if (m.t === 'leave') return leaveRoom(ws);

    const room = ws.room, me = ws.player;
    if (!room || !me) return;

    switch (m.t) {
      case 's': // estado do jogador -> demais
        m.id = me.slot;
        broadcast(room, m, ws);
        break;
      case 'b': // estado dos bots (apenas o host)
        if (me.slot === room.host) broadcast(room, m, ws);
        break;
      case 'p': // soco (proprio ou de bot controlado pelo host)
        if (m.id !== undefined && me.slot !== room.host && m.id !== me.slot) return;
        m.id = m.id !== undefined ? m.id : me.slot;
        broadcast(room, m, ws);
        break;
      case 'h': // dano/empurrao
      case 'd': // morte
        if (typeof m.id !== 'number') return;
        broadcast(room, m, ws);
        break;
    }
  });
  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => {});
});

// derruba conexoes mortas e limpa salas antigas
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  });
  const now = Date.now();
  for (const r of rooms) if (now - r.startAt > MAX_MATCH_MS && !r.players.length) rooms.delete(r);
}, 15000);

server.listen(PORT, () => console.log('Block Dash 3D rodando em http://localhost:' + PORT));
