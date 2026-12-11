// Carr Tuner: serve o index.html e sincroniza os jogadores por WebSocket
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX = 40;

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('404'); }
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(500); return res.end('index.html não encontrado'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });
const players = new Map(), cars = {}, slots = [], dead = new Set(), moved = new Set();
let nextId = 1, seq = 0;

const num = v => Number.isFinite(+v) ? +v : 0;
const send = (ws, m) => { if (ws.readyState === 1) ws.send(JSON.stringify(m)); };
const all = (m, except) => { for (const ws of wss.clients) if (ws !== except) send(ws, m); };
const pub = p => ({ id: p.id, name: p.name, w: p.w, x: p.x, z: p.z, f: p.f, v: p.v, j: p.j, s: p.s, l: p.l, car: p.car });
const online = () => all({ t: 'n', n: wss.clients.size });
const state = (p, m) => { for (const k of ['x', 'z', 'f', 'v', 'j', 's', 'l']) p[k] = num(m[k]); p.w = m.w === 2 ? 2 : 1; };

function enterCar(ws, p, car, buy, slot) {
  if (!car || typeof car.k !== 'string') return;
  const cid = Number.isInteger(car.cid) ? car.cid : -1;
  if (cid >= 0) {
    const c = cars[cid];
    if (dead.has(cid) || (c && c.o && c.o !== p.id) || (buy && c))
      return send(ws, { t: 'deny', cid, buy: !!buy });
    cars[cid] = { o: p.id, mod: car.mod, x: p.x, z: p.z, h: p.f, w: p.w };
  }
  p.car = car;
  all({ t: 'co', id: p.id, car }, ws);
  if (buy && cid >= 0 && Number.isInteger(slot) && slot >= 0 && slot < 50) {
    const novo = 1000 + slot * 100 + (seq++ % 100);
    delete cars[novo]; dead.delete(novo);
    slots[slot] = { cid: novo };
    all({ t: 'rs', slot, cid: novo });
  }
}

function leaveCar(ws, p, park) {
  const cid = p.car && Number.isInteger(p.car.cid) ? p.car.cid : -1;
  const pk = park && { x: num(park.x), z: num(park.z), h: num(park.h), w: park.w === 2 ? 2 : 1, mod: p.car && p.car.mod };
  if (cid >= 0 && pk) cars[cid] = { o: 0, ...pk };
  p.car = null;
  all({ t: 'cx', id: p.id, cid, park: pk }, ws);
}

function quit(ws) {
  const p = ws.p; if (!p) return;
  if (p.car) leaveCar(ws, p, { x: p.x, z: p.z, h: p.f, w: p.w });
  players.delete(p.id); moved.delete(p.id); ws.p = null;
  all({ t: 'l', id: p.id }, ws);
}

wss.on('connection', ws => {
  ws.id = nextId++; ws.alive = true;
  ws.on('pong', () => ws.alive = true);
  ws.on('error', () => {});
  ws.on('close', () => { quit(ws); online(); });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const p = ws.p;
    switch (m.t) {
      case 'hello':
        send(ws, { t: 'hi', id: ws.id, tk: typeof m.tk === 'string' ? m.tk : crypto.randomUUID(), n: wss.clients.size });
        online(); break;
      case 'ping': send(ws, { t: 'pong', ts: m.ts }); break;
      case 'join': {
        quit(ws);
        if (players.size >= MAX) return send(ws, { t: 'full' });
        const n = { id: ws.id, name: String(m.name || 'Jogador').replace(/[<>\u0000-\u001f]/g, '').slice(0, 16), car: null };
        state(n, m); ws.p = n; players.set(n.id, n);
        send(ws, { t: 'welcome', p: [...players.values()].filter(o => o !== n).map(pub), cars, slots, dead: [...dead], n: wss.clients.size });
        all({ t: 'j', p: pub(n) }, ws);
        if (m.car) enterCar(ws, n, m.car, m.buy, m.slot);
        break;
      }
      case 'u': {
        if (!p) return;
        const w = p.w; state(p, m); moved.add(p.id);
        if (w !== p.w) all({ t: 'j', p: pub(p) }, ws);
        break;
      }
      case 'c':
        if (!p) return;
        if (m.dead) {
          const cid = m.cid;
          if (Number.isInteger(cid) && cid >= 0) {
            dead.add(cid); delete cars[cid]; all({ t: 'cd', cid }, ws);
            if (m.rs) setTimeout(() => { dead.delete(cid); all({ t: 'cr', cid }); }, 30000);
          }
          p.car = null; all({ t: 'cx', id: p.id, cid: -1 }, ws);
        } else if (m.park) leaveCar(ws, p, m.park);
        else if (m.car) {
          if (p.car && p.car.cid === m.car.cid && p.car.k === m.car.k) { // só mudou o tuning
            p.car = m.car; if (cars[m.car.cid]) cars[m.car.cid].mod = m.car.mod;
            all({ t: 'co', id: p.id, car: m.car }, ws);
          } else enterCar(ws, p, m.car, m.buy, m.slot);
        }
        break;
      case 'x': if (p) all({ t: 'x', id: p.id }, ws); break;
      case 'leave': quit(ws); break;
    }
  });
});

setInterval(() => { // posições ~15 vezes por segundo
  if (!moved.size) return;
  const d = [...moved].map(id => players.get(id)).filter(Boolean).map(p => [p.id, p.x, p.z, p.f, p.v, p.j, p.s, p.l]);
  moved.clear(); all({ t: 's', d });
}, 66);
setInterval(() => { // derruba conexões mortas
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 15000);

server.listen(PORT, () => console.log('Carr Tuner em http://localhost:' + PORT));
