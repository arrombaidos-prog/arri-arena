'use strict';
/**
 * CARR TUNER — Servidor do MUNDO ABERTO ONLINE
 * ------------------------------------------------------------------
 * - Uma única instância de mundo, sempre aberta (sem salas / partidas).
 * - Serve o index.html e o WebSocket na mesma porta.
 * - O servidor é dono da identidade (id/token) de cada conexão: um cliente
 *   só consegue alterar o PRÓPRIO jogador. Nenhuma mensagem aceita "id alvo".
 * - Validação/saneamento de tudo que chega, rate-limit, limite por IP,
 *   heartbeat, reconexão com período de graça e persistência dos carros.
 *
 * Variáveis de ambiente (todas opcionais):
 *   PORT          porta HTTP/WS                       (padrão 3000)
 *   MAX_PLAYERS   máximo de jogadores no mundo        (padrão 100)
 *   MAX_PER_IP    conexões simultâneas por IP         (padrão 10)
 *   ORIGINS       lista de origens permitidas, separadas por vírgula
 *   DATA_FILE     arquivo de persistência             (padrão ./world-state.json)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT, 10) || 3000;
const MAX_PLAYERS = parseInt(process.env.MAX_PLAYERS, 10) || 100;
const MAX_PER_IP = parseInt(process.env.MAX_PER_IP, 10) || 10;
const ORIGINS = (process.env.ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'world-state.json');
const INDEX_FILE = path.join(__dirname, 'index.html');

const TICK_MS = 1000 / 15;       // 15 atualizações/s para os clientes
const GRACE_MS = 5000;           // tempo para reconectar sem "piscar" no mundo
const HEARTBEAT_MS = 8000;       // ping/pong para detectar conexões mortas
const LIMIT = 260;               // limite do mapa (cidade 2 vai até ±204)
const SLOT_COUNT = 6;            // vitrine da concessionária
const SLOT_RESTOCK_MS = 30000;   // reposição de um carro comprado na vitrine
const CAR_RESPAWN_MS = 90000;    // carro destruído volta ao ponto original
const KEY_RE = /^[a-z0-9]{2,10}$/;

/* ---------------------------------------------------------------- estado */
let nextId = 1;
const idents = new Map();   // token -> P (jogador/identidade)
const players = new Map();  // id -> P (apenas quem está NO mundo)
const carOwner = new Map(); // cid -> id do jogador que está dirigindo
const carPark = new Map();  // cid -> {x,z,h,w,col,mod} (carro estacionado)
const deadCars = new Map(); // cid -> true (destruído) / respawn agendado
const slots = [];           // vitrine: {cid:null|number, gen:number, sold:boolean}
for (let i = 0; i < SLOT_COUNT; i++) slots.push({ cid: null, gen: 0, sold: false });
let dirtyWorld = false;
const ipCount = new Map();

/* ---------------------------------------------------------- persistência */
function loadState() {
  try {
    const j = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    if (j && Array.isArray(j.parks)) {
      for (const [cid, v] of j.parks) {
        if (Number.isInteger(cid) && v) carPark.set(cid, v);
      }
    }
    if (j && Array.isArray(j.slots)) {
      j.slots.slice(0, SLOT_COUNT).forEach((s, i) => {
        if (s) {
          slots[i] = { cid: Number.isInteger(s.cid) ? s.cid : null, gen: s.gen | 0, sold: !!s.sold };
          if (slots[i].sold) scheduleRestock(i);
        }
      });
    }
    if (j && Array.isArray(j.dead)) j.dead.forEach(c => { if (Number.isInteger(c)) deadCars.set(c, true); });
    console.log('[mundo] estado restaurado:', carPark.size, 'carros estacionados');
  } catch (e) { /* primeira execução */ }
}
function saveState() {
  if (!dirtyWorld) return;
  dirtyWorld = false;
  const data = JSON.stringify({
    parks: [...carPark.entries()],
    slots: slots.map(s => ({ cid: s.cid, gen: s.gen, sold: s.sold })),
    dead: [...deadCars.keys()]
  });
  const tmp = DATA_FILE + '.tmp';
  fs.writeFile(tmp, data, err => {
    if (err) return;
    fs.rename(tmp, DATA_FILE, () => {});
  });
}
loadState();
setInterval(saveState, 20000).unref();

/* ----------------------------------------------------------- utilidades */
const num = (v, lo, hi, d) => {
  v = Number(v);
  if (!Number.isFinite(v)) return d;
  return v < lo ? lo : v > hi ? hi : v;
};
const r2 = v => Math.round(v * 100) / 100;
const r1 = v => Math.round(v * 10) / 10;
function cleanName(n) {
  n = String(n == null ? '' : n).replace(/[\u0000-\u001f\u007f<>&"'`\\]/g, '').replace(/\s+/g, ' ').trim();
  return Array.from(n).slice(0, 16).join('');
}
function cleanMod(m) {
  if (!m || typeof m !== 'object') return null;
  return {
    col: m.col == null ? null : (Number.isInteger(m.col) ? Math.max(0, Math.min(0xffffff, m.col)) : null),
    ex: num(m.ex, 0, 4, 0) | 0, wg: num(m.wg, 0, 4, 0) | 0,
    sun: num(m.sun, 0, 1, 0) | 0, rb: num(m.rb, 0, 4, 0) | 0
  };
}
function cleanCar(c) {
  if (!c || typeof c !== 'object') return null;
  if (typeof c.k !== 'string' || !KEY_RE.test(c.k)) return null;
  const cid = Number.isInteger(c.cid) ? c.cid : -1;
  if (cid < -1 || cid > 9999) return null;
  return {
    k: c.k,
    col: Number.isInteger(c.col) ? Math.max(0, Math.min(0xffffff, c.col)) : 0x888888,
    cid,
    mod: cleanMod(c.mod)
  };
}
function send(ws, obj) {
  if (!ws || ws.readyState !== 1) return;
  if (ws.bufferedAmount > 2 * 1024 * 1024) return; // cliente lento: pula
  ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
}
function broadcast(obj, exceptId, onlyW) {
  const s = JSON.stringify(obj);
  for (const p of players.values()) {
    if (p.id === exceptId) continue;
    if (onlyW && p.w !== onlyW) continue;
    send(p.ws, s);
  }
}
const snap = p => ({
  id: p.id, name: p.name, w: p.w, x: r2(p.x), z: r2(p.z), f: r2(p.f),
  v: r1(p.v), j: r2(p.j), s: r2(p.s), l: p.l, car: p.car
});

/* ------------------------------------------------------- mundo / carros */
function carsTable() {
  const t = {};
  for (const [cid, v] of carPark) t[cid] = { o: 0, x: v.x, z: v.z, h: v.h, w: v.w, mod: v.mod };
  for (const [cid, pid] of carOwner) {
    const p = players.get(pid);
    if (p) t[cid] = { o: p.id, x: r2(p.x), z: r2(p.z), h: r2(p.f), w: p.w, mod: p.car ? p.car.mod : null };
  }
  return t;
}
function sendWelcome(p) {
  const group = [];
  for (const q of players.values()) if (q.w === p.w && q.id !== p.id) group.push(snap(q));
  send(p.ws, {
    t: 'welcome', id: p.id, n: players.size, p: group,
    cars: carsTable(),
    slots: slots.map(s => (s.cid != null && !s.sold ? { cid: s.cid } : null)),
    dead: [...deadCars.keys()]
  });
}
function freeCar(p, park) {
  // libera o carro que o jogador estava dirigindo e o deixa estacionado
  if (!p.car) return;
  const cid = p.car.cid, car = p.car;
  p.car = null;
  if (cid >= 0 && carOwner.get(cid) === p.id) {
    carOwner.delete(cid);
    const pk = {
      x: r2(park ? park.x : p.x), z: r2(park ? park.z : p.z),
      h: r2(park ? park.h : p.f), w: park ? park.w : p.w,
      mod: car.mod
    };
    carPark.set(cid, pk);
    dirtyWorld = true;
    broadcast({ t: 'cx', id: p.id, cid, park: pk }, p.id);
  } else {
    broadcast({ t: 'cx', id: p.id, cid: -1 }, p.id);
  }
}
function scheduleRestock(i) {
  const s = slots[i];
  setTimeout(() => {
    s.gen += 1;
    s.cid = 1000 + i * 100 + s.gen;
    s.sold = false;
    dirtyWorld = true;
    broadcast({ t: 'rs', slot: i, cid: s.cid });
  }, SLOT_RESTOCK_MS).unref();
}
function claimCar(p, m) {
  const car = cleanCar(m.car);
  if (!car) return;
  const cid = car.cid;
  const deny = () => send(p.ws, { t: 'deny', cid, buy: !!m.buy });
  // mesma posse: apenas atualização de visual (tuning)
  if (p.car && p.car.cid === cid && cid >= 0) {
    p.car = car;
    broadcast({ t: 'co', id: p.id, car }, p.id);
    return;
  }
  if (cid >= 0) {
    if (deadCars.has(cid)) return deny();
    const ow = carOwner.get(cid);
    if (ow && ow !== p.id) return deny();
    const slot = Number.isInteger(m.slot) && m.slot >= 0 && m.slot < SLOT_COUNT ? m.slot : -1;
    if (m.buy && slot >= 0) {
      const s = slots[slot];
      if (s.sold || carPark.has(cid) || carOwner.has(cid)) return deny();
      if (s.cid != null && s.cid !== cid) return deny();
      s.sold = true; s.cid = null; dirtyWorld = true;
      scheduleRestock(slot);
    } else if (m.buy) return deny();
  }
  if (p.car) freeCar(p, null);
  p.car = car;
  if (cid >= 0) { carOwner.set(cid, p.id); carPark.delete(cid); dirtyWorld = true; }
  broadcast({ t: 'co', id: p.id, car }, p.id);
}
function destroyCar(p, m) {
  const cid = Number.isInteger(m.cid) ? m.cid : -1;
  if (p.car && p.car.cid === cid) p.car = null;
  if (cid < 0 || cid > 9999) return;
  if (carOwner.get(cid) !== p.id && !(carPark.has(cid))) return;
  carOwner.delete(cid); carPark.delete(cid);
  deadCars.set(cid, true); dirtyWorld = true;
  broadcast({ t: 'cd', id: p.id, cid });
  if (m.rs) {
    setTimeout(() => {
      deadCars.delete(cid); dirtyWorld = true;
      broadcast({ t: 'cr', cid });
    }, CAR_RESPAWN_MS).unref();
  }
}

/* --------------------------------------------------------- jogadores */
function setState(p, m) {
  p.x = num(m.x, -LIMIT, LIMIT, p.x);
  p.z = num(m.z, -LIMIT, LIMIT, p.z);
  p.f = num(m.f, -50, 50, p.f);
  p.v = num(m.v, -80, 80, p.v);
  p.j = num(m.j, 0, 8, p.j);
  p.s = num(m.s, -1, 1, p.s);
  p.l = num(m.l, 0, 15, p.l) | 0;
  p.dirty = true;
}
function changeWorld(p, w) {
  if (p.w === w) return;
  const old = p.w;
  broadcast({ t: 'l', id: p.id }, p.id, old);
  p.w = w;
  sendWelcome(p);
  broadcast({ t: 'j', p: snap(p) }, p.id, w);
}
function removePlayer(p, why) {
  if (p.gone) { clearTimeout(p.gone); p.gone = null; }
  const was = players.delete(p.id);
  idents.delete(p.token);
  if (was) {
    freeCar(p, null);
    broadcast({ t: 'l', id: p.id }, p.id, p.w);
    console.log(`[-] ${p.name} (#${p.id}) saiu (${why}). online=${players.size}`);
  }
  p.joined = false;
}
function onJoin(p, m) {
  if (!p.joined && players.size >= MAX_PLAYERS) {
    send(p.ws, { t: 'full', max: MAX_PLAYERS });
    return;
  }
  p.name = cleanName(m.name) || ('Jogador' + p.id);
  const w = m.w === 2 ? 2 : 1;
  const already = p.joined;
  p.w = w;
  setState(p, m);
  p.joined = true;
  players.set(p.id, p);
  if (m.car) { const c = cleanCar(m.car); if (c) claimCar(p, { car: c, buy: m.buy, slot: m.slot }); }
  sendWelcome(p);
  if (!already) {
    broadcast({ t: 'j', p: snap(p) }, p.id, p.w);
    console.log(`[+] ${p.name} (#${p.id}) entrou. online=${players.size}`);
  }
}

function handle(p, m) {
  switch (m.t) {
    case 'join': onJoin(p, m); break;
    case 'leave':
      if (p.joined) {
        removePlayer(p, 'saiu');
        // mantém a conexão aberta: novo token para um próximo "Jogar"
        p.token = crypto.randomBytes(12).toString('hex');
        idents.set(p.token, p);
        send(p.ws, { t: 'hi', id: p.id, tk: p.token, n: players.size });
      }
      break;
    case 'u': {
      if (!p.joined) return;
      setState(p, m);
      const w = m.w === 2 ? 2 : 1;
      if (w !== p.w) changeWorld(p, w);
      break;
    }
    case 'c': {
      if (!p.joined) return;
      if (m.dead) return destroyCar(p, m);
      if (m.car) return claimCar(p, m);
      let park = null;
      if (m.park && typeof m.park === 'object') {
        const px = num(m.park.x, -LIMIT, LIMIT, p.x), pz = num(m.park.z, -LIMIT, LIMIT, p.z);
        // o carro só pode ficar perto de onde o jogador realmente está
        if (Math.hypot(px - p.x, pz - p.z) <= 80) {
          park = { x: px, z: pz, h: num(m.park.h, -50, 50, p.f), w: m.park.w === 2 ? 2 : 1 };
        }
      }
      freeCar(p, park);
      break;
    }
    case 'x': {
      if (!p.joined) return;
      const n = Date.now();
      if (n - p.lastPunch < 300) return;
      p.lastPunch = n;
      broadcast({ t: 'x', id: p.id }, p.id, p.w);
      break;
    }
    case 'ping': send(p.ws, { t: 'pong', ts: num(m.ts, 0, 1e15, 0) }); break;
    default: break;
  }
}

/* ------------------------------------------------------------- HTTP */
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ ok: true, players: players.size }));
  }
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX_FILE, (err, buf) => {
      if (err) { res.writeHead(500); return res.end('index.html não encontrado'); }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-cache',
        'X-Content-Type-Options': 'nosniff'
      });
      res.end(req.method === 'HEAD' ? undefined : buf);
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('404');
});

const wss = new WebSocketServer({ server, maxPayload: 4096, perMessageDeflate: false });

wss.on('connection', (ws, req) => {
  const fwd = (req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  const ip = fwd || req.socket.remoteAddress || '?';
  const origin = req.headers.origin;
  if (ORIGINS.length && origin && !ORIGINS.includes(origin)) return ws.close(1008, 'origem');
  const cnt = (ipCount.get(ip) || 0) + 1;
  if (cnt > MAX_PER_IP) return ws.close(1008, 'muitas conexoes');
  ipCount.set(ip, cnt);

  ws.isAlive = true;
  ws.p = null;
  ws.tokens = 60;            // rate limit: balde de mensagens
  ws.lastRefill = Date.now();
  ws.strikes = 0;
  const helloTimer = setTimeout(() => { if (!ws.p) ws.close(1008, 'sem hello'); }, 6000);

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    ws.isAlive = true;
    const now = Date.now();
    ws.tokens = Math.min(80, ws.tokens + (now - ws.lastRefill) * 0.06); // ~60 msg/s
    ws.lastRefill = now;
    if (ws.tokens < 1) { if (++ws.strikes > 200) ws.close(1008, 'flood'); return; }
    ws.tokens -= 1;
    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m !== 'object' || typeof m.t !== 'string') return;

    if (!ws.p) {
      if (m.t !== 'hello') return;
      clearTimeout(helloTimer);
      let p = typeof m.tk === 'string' ? idents.get(m.tk) : null;
      if (p) {
        // reconexão: retoma a mesma identidade dentro do período de graça
        if (p.gone) { clearTimeout(p.gone); p.gone = null; }
        if (p.ws && p.ws !== ws) { try { p.ws.close(4001, 'substituida'); } catch (e) {} }
        p.ws = ws;
      } else {
        const id = nextId++;
        p = {
          id, token: crypto.randomBytes(12).toString('hex'), ws, name: 'Jogador' + id,
          joined: false, w: 1, x: 0, z: 0, f: 0, v: 0, j: 0, s: 0, l: 0,
          car: null, dirty: false, gone: null, lastPunch: 0
        };
        idents.set(p.token, p);
      }
      ws.p = p;
      send(ws, { t: 'hi', id: p.id, tk: p.token, n: players.size });
      return;
    }
    handle(ws.p, m);
  });

  ws.on('close', () => {
    clearTimeout(helloTimer);
    ipCount.set(ip, Math.max(0, (ipCount.get(ip) || 1) - 1));
    const p = ws.p;
    if (!p || p.ws !== ws) return;
    p.ws = null;
    if (p.joined) {
      // some do mundo se não voltar em GRACE_MS (reconectar mantém tudo)
      p.gone = setTimeout(() => removePlayer(p, 'desconectou'), GRACE_MS);
    } else {
      idents.delete(p.token);
    }
  });

  ws.on('error', () => {});
});

/* ----------------------------------------------- loop de sincronização */
setInterval(() => {
  const groups = { 1: [], 2: [] };
  for (const p of players.values()) {
    if (p.dirty) {
      p.dirty = false;
      groups[p.w].push(p);
    }
  }
  for (const w of [1, 2]) {
    const dirty = groups[w];
    if (!dirty.length) continue;
    const arr = dirty.map(p => [p.id, r2(p.x), r2(p.z), r2(p.f), r1(p.v), r2(p.j), r2(p.s), p.l]);
    const msg = JSON.stringify({ t: 's', d: arr });
    for (const q of players.values()) {
      if (q.w !== w) continue;
      if (dirty.length === 1 && dirty[0].id === q.id) continue; // não ecoa para si mesmo
      send(q.ws, msg);
    }
  }
}, TICK_MS);

// contagem de online + keepalive para todos (inclui quem ainda está no lobby)
setInterval(() => {
  const s = JSON.stringify({ t: 'n', n: players.size });
  for (const ws of wss.clients) send(ws, s);
}, 2000);

// heartbeat: derruba conexões mortas (celular sem sinal, etc.)
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  }
}, HEARTBEAT_MS);

/* --------------------------------------------------------------- start */
server.listen(PORT, () => {
  console.log(`🌎 Carr Tuner — mundo aberto online em http://localhost:${PORT}`);
});

function shutdown() {
  for (const p of [...players.values()]) freeCar(p, null);
  dirtyWorld = true;
  saveState();
  setTimeout(() => process.exit(0), 300);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
