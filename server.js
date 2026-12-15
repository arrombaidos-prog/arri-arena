'use strict';
/**
 * GOLLKEPPER - servidor online
 *  - serve o index.html
 *  - matchmaking: procura outro jogador real por até 6s; se não achar, manda { t:'bot' }
 *  - relay: repassa em tempo real as mensagens entre os dois jogadores da partida
 *
 * Modelo de sincronização: o jogador "host" roda a física da bola (autoridade) e envia
 * snapshots ~30x/s; o "guest" envia seus comandos. O servidor só faz o pareamento e o relay.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const SEARCH_MS = 6000;
const INDEX = path.join(__dirname, 'index.html');
const RELAY = new Set(['s', 'i', 'a', 'g', 'r']); // snapshot, input, ação/chute, gol, reinício

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500); return res.end('index.html não encontrado'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
  } else if (url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, online: wss.clients.size, waiting: queue.length, matches: rooms }));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('404');
  }
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 2048 });
let queue = [];   // sockets esperando oponente
let rooms = 0;    // partidas ativas (só estatística)

const clean = (s, d) => String(s == null ? d : s).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 12) || d;
const idx = (v, n) => { v = v | 0; return v >= 0 && v < n ? v : 0; };
const tx = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function unqueue(ws) {
  clearTimeout(ws.timer);
  ws.timer = null;
  queue = queue.filter(s => s !== ws);
}

function leaveRoom(ws, notify) {
  const p = ws.partner;
  if (!p) return;
  ws.partner = null;
  if (p.partner === ws) {
    p.partner = null;
    rooms = Math.max(0, rooms - 1);
    if (notify) tx(p, { t: 'left' });
  }
}

function find(ws, m) {
  leaveRoom(ws, true);
  unqueue(ws);
  ws.info = { n: clean(m.n, 'Jogador'), u: idx(m.u, 6), g: idx(m.g, 5) };

  // procura alguém que já está esperando
  while (queue.length) {
    const other = queue.shift();
    clearTimeout(other.timer);
    other.timer = null;
    if (other === ws || other.readyState !== 1) continue;
    ws.partner = other;
    other.partner = ws;
    rooms++;
    // quem esperava mais tempo é o host (roda a física)
    tx(other, { t: 'match', role: 'host', opp: ws.info });
    tx(ws, { t: 'match', role: 'guest', opp: other.info });
    return;
  }

  // ninguém: entra na fila e, passado o tempo, vira partida contra BOT
  const wait = Math.min(SEARCH_MS, Math.max(300, Number(m.w) || SEARCH_MS));
  queue.push(ws);
  ws.timer = setTimeout(() => {
    ws.timer = null;
    queue = queue.filter(s => s !== ws);
    tx(ws, { t: 'bot' });
  }, wait);
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.partner = null;
  ws.timer = null;
  ws.count = 0;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data) => {
    ws.count++; // limite simples de mensagens por segundo
    if (ws.count > 240) return;
    const raw = data.toString();
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (RELAY.has(m.t)) {
      const p = ws.partner;
      if (p && p.readyState === 1) p.send(raw);
      return;
    }
    switch (m.t) {
      case 'ping': tx(ws, { t: 'pong', c: m.c }); break;
      case 'find': find(ws, m); break;
      case 'cancel': unqueue(ws); leaveRoom(ws, true); break;
      case 'leave': leaveRoom(ws, true); break;
    }
  });

  ws.on('close', () => { unqueue(ws); leaveRoom(ws, true); });
  ws.on('error', () => {});
});

setInterval(() => { wss.clients.forEach(ws => { ws.count = 0; }); }, 1000);
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 20000);

server.listen(PORT, () => console.log('GOLLKEPPER online em http://localhost:' + PORT));
