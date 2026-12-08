'use strict';
/*
 * Block Dash 3D - servidor online
 *  - serve o index.html
 *  - WebSocket no mesmo host/porta (o cliente conecta em location.host)
 *  - matchmaking: "BATTLE" => entra numa sala aberta ou cria uma nova
 *  - o servidor é um relay autoritativo só para sala/slots/relógio; a
 *    simulação é feita nos clientes (o host da sala controla os bots)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT, 10) || 3000;
const MAX_PLAYERS = 8;          // o cliente tem 8 slots
const LOBBY_MS = 10000;         // tempo da tela de sorteio do mapa (cliente mostra 10s)
const JOIN_CUTOFF_MS = 2500;    // não aceita novos jogadores nos últimos segundos
const MAX_MSGS_PER_SEC = 240;   // acima disso descarta; muito acima derruba
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);

const INDEX = path.join(__dirname, 'index.html');

// ---------- HTTP ----------
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500, { 'Content-Type': 'text/plain' }); return res.end('index.html não encontrado'); }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-cache',
        'X-Content-Type-Options': 'nosniff'
      });
      res.end(data);
    });
  } else if (url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, players: online }));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('404');
  }
});

// ---------- Salas ----------
const rooms = new Map();
let online = 0;
let roomSeq = 0;

const now = () => Date.now();
const rand32 = () => crypto.randomInt(0, 2 ** 32);
const num = (v, lim) => (typeof v === 'number' && isFinite(v)) ? Math.max(-lim, Math.min(lim, v)) : 0;
const slotOf = v => (Number.isInteger(v) && v >= 0 && v < MAX_PLAYERS) ? v : -1;
const cleanSkin = s => (typeof s === 'string' && /^[a-z0-9_-]{0,12}$/i.test(s)) ? s : '';

function send(ws, o) {
  if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (_) {} }
}
function broadcast(room, o, except) {
  const msg = JSON.stringify(o);
  for (const p of room.players.values()) {
    if (p.ws !== except && p.ws.readyState === 1) { try { p.ws.send(msg); } catch (_) {} }
  }
}

function openRoom() {
  // sala ainda no sorteio de mapa, com vaga; prefere a mais cheia
  let best = null;
  const t = now();
  for (const r of rooms.values()) {
    if (r.startAt - t > JOIN_CUTOFF_MS && r.players.size < MAX_PLAYERS) {
      if (!best || r.players.size > best.players.size) best = r;
    }
  }
  return best;
}

function createRoom() {
  const room = { id: ++roomSeq, seed: rand32(), startAt: now() + LOBBY_MS, players: new Map(), host: -1 };
  rooms.set(room.id, room);
  return room;
}

function joinRoom(ws, skin) {
  leaveRoom(ws);
  const room = openRoom() || createRoom();
  let slot = 0;
  while (room.players.has(slot)) slot++;
  const player = { ws, slot, skin };
  room.players.set(slot, player);
  ws.room = room; ws.slot = slot;
  if (room.host < 0) room.host = slot;
  send(ws, {
    t: 'room', me: slot, seed: room.seed, host: room.host, startAt: room.startAt,
    players: [...room.players.values()].map(p => ({ slot: p.slot, skin: p.skin }))
  });
  broadcast(room, { t: 'pj', slot, skin }, ws);
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  const slot = ws.slot;
  ws.slot = -1;
  const p = room.players.get(slot);
  if (!p || p.ws !== ws) return;
  room.players.delete(slot);
  if (room.players.size === 0) { rooms.delete(room.id); return; }
  broadcast(room, { t: 'l', id: slot });
  if (room.host === slot) {
    room.host = Math.min(...room.players.keys());   // novo host = menor slot
    broadcast(room, { t: 'host', id: room.host });
  }
}

// estado de um personagem: só campos conhecidos, números limitados
function cleanState(o) {
  return {
    x: num(o.x, 80), y: num(o.y, 200), z: num(o.z, 80), r: num(o.r, 20),
    g: o.g !== false, d: !!o.d, v: num(o.v, 80)
  };
}

function onMessage(ws, m) {
  switch (m.t) {
    case 'ping':
      send(ws, { t: 'pong', c: typeof m.c === 'number' ? m.c : 0, s: now() });
      return;
    case 'join':
      joinRoom(ws, cleanSkin(m.skin));
      return;
    case 'leave':
      leaveRoom(ws);
      return;
  }
  const room = ws.room;
  if (!room) return;
  const me = ws.slot, isHost = room.host === me;
  // slot "bot" = sem humano; só o host controla bots
  const botSlot = i => i >= 0 && !room.players.has(i);

  switch (m.t) {
    case 's': // meu estado (20Hz)
      broadcast(room, Object.assign({ t: 's', slot: me }, cleanState(m)), ws);
      break;
    case 'b': { // estados dos bots (só host, só slots sem humano)
      if (!isHost || !Array.isArray(m.a)) break;
      const a = [];
      for (const b of m.a.slice(0, MAX_PLAYERS)) {
        if (b && botSlot(slotOf(b.i))) a.push(Object.assign({ i: b.i }, cleanState(b)));
      }
      if (a.length) broadcast(room, { t: 'b', a }, ws);
      break;
    }
    case 'p': { // soco: meu, ou de um bot (host)
      let id = me;
      if (m.id !== undefined && m.id !== me) {
        if (!isHost || !botSlot(slotOf(m.id))) break;
        id = m.id;
      }
      broadcast(room, { t: 'p', id }, ws);
      break;
    }
    case 'h': { // acerto em alguém (empurrão)
      const id = slotOf(m.id);
      if (id < 0) break;
      broadcast(room, { t: 'h', id, x: num(m.x, 4), z: num(m.z, 4) }, ws);
      break;
    }
    case 'd': { // morte: própria, ou de bot (host)
      const id = slotOf(m.id);
      if (id < 0) break;
      if (id !== me && !(isHost && botSlot(id))) break;
      const w = (typeof m.w === 'string' && /^[a-z]{1,12}$/.test(m.w)) ? m.w : '';
      broadcast(room, { t: 'd', id, w }, ws);
      break;
    }
  }
}

// ---------- WebSocket ----------
const wss = new WebSocketServer({
  server,
  maxPayload: 8192,
  verifyClient: ({ origin }) => !ALLOWED_ORIGINS.length || ALLOWED_ORIGINS.includes(origin)
});

wss.on('connection', ws => {
  online++;
  ws.isAlive = true; ws.room = null; ws.slot = -1;
  let win = now(), cnt = 0;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', data => {
    const t = now();
    if (t - win >= 1000) { win = t; cnt = 0; }
    if (++cnt > MAX_MSGS_PER_SEC) { if (cnt > MAX_MSGS_PER_SEC * 4) ws.terminate(); return; }
    let m;
    try { m = JSON.parse(data.toString()); } catch (_) { return; }
    if (!m || typeof m !== 'object' || typeof m.t !== 'string') return;
    try { onMessage(ws, m); } catch (e) { console.error('erro msg:', e.message); }
  });
  ws.on('close', () => { online--; leaveRoom(ws); });
  ws.on('error', () => {});
});

// derruba conexões mortas (celular que perdeu sinal) a cada 15s
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 15000);

server.listen(PORT, () => console.log('Block Dash online na porta ' + PORT));
