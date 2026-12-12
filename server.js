'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAXP = 40, TICK = 66, SLOTS = 6, RESTOCK = 20000, REVIVE = 30000;
const FILES = { '/': 'index.html', '/index.html': 'index.html' };

const server = http.createServer((req, res) => {
  const f = FILES[req.url.split('?')[0]];
  if (!f) { res.writeHead(404); return res.end('404'); }
  fs.readFile(path.join(__dirname, f), (e, d) => {
    if (e) { res.writeHead(500); return res.end('erro'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(d);
  });
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

let nextId = 1, nextCar = 0;
const players = new Map();   // id -> p (conectados)
const sessions = new Map();  // token -> id (reconexão)
const cars = {};             // cid -> { o, x, z, h, w, mod }
const dead = new Set();
const slots = new Array(SLOTS).fill(null);

const num = (v, d = 0) => (typeof v === 'number' && isFinite(v) ? v : d);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const all = (o, except) => { const m = JSON.stringify(o); players.forEach(p => { if (p.joined && p.id !== except && p.ws.readyState === 1) p.ws.send(m); }); };
const everyone = o => { const m = JSON.stringify(o); players.forEach(p => { if (p.ws.readyState === 1) p.ws.send(m); }); };
const pub = p => ({ id: p.id, name: p.name, w: p.w, x: p.x, z: p.z, f: p.f, v: p.v, j: p.j, s: p.s, l: p.l, car: p.car });
const cleanMod = m => m ? { col: m.col == null ? null : num(m.col) | 0, ex: num(m.ex) | 0, wg: num(m.wg) | 0, sun: num(m.sun) | 0, rb: num(m.rb) | 0, cv: num(m.cv) | 0, mt: num(m.mt) | 0, pn: num(m.pn) | 0, wh: num(m.wh) | 0, hl: num(m.hl) | 0, gl: num(m.gl) | 0 } : null;
const cleanCar = c => c && typeof c.k === 'string' ? { k: c.k.slice(0, 8), col: num(c.col) | 0, cid: Number.isInteger(c.cid) ? c.cid : -1, mod: cleanMod(c.mod) } : null;

function releaseCar(p, park) {
  const c = p.car; if (!c) return;
  if (c.cid >= 0 && cars[c.cid] && cars[c.cid].o === p.id) {
    cars[c.cid] = { o: 0, x: park ? park.x : p.x, z: park ? park.z : p.z, h: park ? park.h : p.f, w: park ? park.w : p.w, mod: park ? cleanMod(park.mod) || c.mod : c.mod };
  }
  all({ t: 'cx', id: p.id, cid: c.cid, park: c.cid >= 0 ? cars[c.cid] && { x: cars[c.cid].x, z: cars[c.cid].z, h: cars[c.cid].h, w: cars[c.cid].w, mod: cars[c.cid].mod } : null }, p.id);
  p.car = null;
}

function takeCar(p, c, buy, slot) {
  if (c.cid >= 0) {
    const st = cars[c.cid];
    if ((st && st.o && st.o !== p.id) || dead.has(c.cid) || (buy && st)) {
      send(p.ws, { t: 'deny', cid: c.cid, buy: !!buy }); return false;
    }
    cars[c.cid] = { o: p.id, x: p.x, z: p.z, h: p.f, w: p.w, mod: c.mod };
    if (buy && slot >= 0 && slot < SLOTS) {
      slots[slot] = null;
      setTimeout(() => {
        const cid = 1000 + slot * 100 + (nextCar++ % 100);
        slots[slot] = { cid }; everyone({ t: 'rs', slot, cid });
      }, RESTOCK);
    }
  }
  p.car = c;
  all({ t: 'co', id: p.id, car: c }, p.id);
  return true;
}

function drop(p) {
  if (!players.has(p.id)) return;
  if (p.joined) { releaseCar(p, null); all({ t: 'l', id: p.id }, p.id); }
  players.delete(p.id);
  everyone({ t: 'n', n: players.size });
}

wss.on('connection', ws => {
  if (players.size >= MAXP) { send(ws, { t: 'full' }); return ws.close(); }
  let p = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'hello') {
      if (p) return;
      const old = m.tk && sessions.get(m.tk);
      if (old && players.has(old)) { const o = players.get(old); try { o.ws.close(); } catch (e) {} drop(o); }
      const id = nextId++, tk = Math.random().toString(36).slice(2) + Date.now().toString(36);
      sessions.set(tk, id);
      p = { id, tk, ws, name: 'Jogador', w: 1, x: 0, z: 0, f: 0, v: 0, j: 0, s: 0, l: 0, car: null, joined: false, last: 0 };
      players.set(id, p);
      send(ws, { t: 'hi', id, tk, n: players.size });
      everyone({ t: 'n', n: players.size });
      return;
    }
    if (!p) return;
    switch (m.t) {
      case 'ping': send(ws, { t: 'pong', ts: m.ts }); break;
      case 'join': {
        if (p.joined) drop2(p);
        p.name = String(m.name || '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 16) || 'Jogador ' + p.id;
        p.w = m.w === 2 ? 2 : 1; p.x = num(m.x); p.z = num(m.z); p.f = num(m.f); p.v = num(m.v); p.j = num(m.j); p.s = num(m.s); p.l = num(m.l) | 0;
        p.car = null; p.joined = true;
        const c = cleanCar(m.car);
        const list = []; players.forEach(q => { if (q.joined && q.id !== p.id) list.push(pub(q)); });
        send(ws, { t: 'welcome', cars, slots, dead: [...dead], n: players.size, p: list });
        if (c) takeCar(p, c, !!m.buy, num(m.slot, -1) | 0);
        all({ t: 'j', p: pub(p) }, p.id);
        break;
      }
      case 'u': {
        if (!p.joined) break;
        const n = Date.now(); if (n - p.last < 30) break; p.last = n;
        p.x = num(m.x); p.z = num(m.z); p.f = num(m.f); p.v = num(m.v); p.j = num(m.j); p.s = num(m.s); p.l = num(m.l) | 0; p.w = m.w === 2 ? 2 : 1;
        if (p.car && p.car.cid >= 0 && cars[p.car.cid] && cars[p.car.cid].o === p.id) { const c = cars[p.car.cid]; c.x = p.x; c.z = p.z; c.h = p.f; c.w = p.w; }
        break;
      }
      case 'c': {
        if (!p.joined) break;
        if (m.dead) {
          const cid = num(m.cid, -1) | 0;
          if (p.car && p.car.cid === cid) p.car = null;
          if (cid >= 0) {
            delete cars[cid]; dead.add(cid); all({ t: 'cd', cid }, p.id);
            if (m.rs) setTimeout(() => { dead.delete(cid); everyone({ t: 'cr', cid }); }, REVIVE);
          }
        } else if (m.park) {
          releaseCar(p, { x: num(m.park.x), z: num(m.park.z), h: num(m.park.h), w: m.park.w === 2 ? 2 : 1 });
        } else if (m.car) {
          const c = cleanCar(m.car);
          if (!c) break;
          if (p.car && p.car.cid === c.cid) { p.car = c; if (c.cid >= 0 && cars[c.cid]) cars[c.cid].mod = c.mod; all({ t: 'co', id: p.id, car: c }, p.id); }
          else { if (p.car) releaseCar(p, null); takeCar(p, c, !!m.buy, num(m.slot, -1) | 0); }
        }
        break;
      }
      case 'x': if (p.joined) all({ t: 'x', id: p.id }, p.id); break;
      case 'leave': drop2(p); break;
    }
  });
  function drop2(q) { if (q.joined) { releaseCar(q, null); all({ t: 'l', id: q.id }, q.id); q.joined = false; } }
  ws.on('close', () => { if (p) { drop(p); sessions.delete(p.tk); } });
  ws.on('error', () => {});
});

setInterval(() => {
  const d = []; players.forEach(p => { if (p.joined) d.push([p.id, p.x, p.z, p.f, p.v, p.j, p.s, p.l, p.w]); });
  if (d.length > 1) all({ t: 's', d });
}, TICK);

setInterval(() => wss.clients.forEach(ws => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); }), 15000);

server.listen(PORT, () => console.log('Carr Tuner rodando em http://localhost:' + PORT));
