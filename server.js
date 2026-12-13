'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAXP = 40, TICK = 66, SLOTS = 24, RESTOCK = 20000, REVIVE = 30000;
// SLOTS = vagas de vitrine com estoque controlado pelo servidor (lojas 1, 4 e a da BMW M3 = 24 carros no index.html). Os carros das lojas 2 e 3 (inclui o Fiat Fastback) nao usam vaga.
const DYN = 100000; // ids >= DYN = carros sem id fixo no mapa (comprados/salvos/etc.), criados pelos jogadores
const FILES = { '/': 'index.html', '/index.html': 'index.html' };

/* ================= CONTAS + SALVAMENTO NA NUVEM =================
   Cada jogador tem uma conta (usuario + senha). O progresso (todas as chaves ct_* do navegador:
   dinheiro, casas, carros, tuning, ficha, empregos...) e gravado em disco no servidor e restaurado
   automaticamente em qualquer navegador/aparelho. Mantem varios backups rotativos por conta.
   IMPORTANTE: em hospedagem com disco efemero (Render free, Heroku...) a pasta de dados e apagada a
   cada deploy. Use um disco persistente e aponte DATA_DIR para ele (ex.: DATA_DIR=/var/data). */
const crypto = require('crypto');
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const ACC_DIR = path.join(DATA, 'accounts'), BAK_DIR = path.join(DATA, 'backups');
fs.mkdirSync(ACC_DIR, { recursive: true }); fs.mkdirSync(BAK_DIR, { recursive: true });
const DAY_DIR = path.join(DATA, 'daily'), DAY_KEEP = 14; // 1 copia por dia de jogo
fs.mkdirSync(DAY_DIR, { recursive: true });
const BAK_EVERY = 10 * 60 * 1000, BAK_KEEP = 20, MAX_BODY = 400 * 1024, MAX_DATA = 300 * 1024;

const uKey = u => { u = String(u || '').trim().toLowerCase(); return /^[a-z0-9_]{3,16}$/.test(u) ? u : null; };
const accFile = k => path.join(ACC_DIR, k + '.json');
const readAcc = k => { try { return JSON.parse(fs.readFileSync(accFile(k), 'utf8')); } catch (e) { return null; } };
function writeJSON(file, o) { const tmp = file + '.' + process.pid + '.tmp'; fs.writeFileSync(tmp, JSON.stringify(o)); fs.renameSync(tmp, file); }
const pwHash = (p, salt) => crypto.scryptSync(String(p), salt, 32).toString('hex');
const sha = t => crypto.createHash('sha256').update(String(t)).digest('hex');
const same = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const fails = new Map(); // ip -> [timestamps] (limite de tentativas de senha)
function tooMany(ip) { const n = Date.now(), l = (fails.get(ip) || []).filter(t => n - t < 600000); fails.set(ip, l); return l.length >= 12; }
const failed = ip => { const l = fails.get(ip) || []; l.push(Date.now()); fails.set(ip, l); };

function auth(b) {
  const k = uKey(b.u), acc = k && readAcc(k);
  if (!acc || !b.t) return null;
  const h = sha(b.t);
  return acc.tokens.some(t => same(t, h)) ? { k, acc } : null;
}
function daily(k, acc) {
  const f = path.join(DAY_DIR, k + '.' + new Date().toISOString().slice(0, 10) + '.json');
  if (fs.existsSync(f)) return;
  writeJSON(f, { ts: acc.ts, data: acc.data });
  const old = fs.readdirSync(DAY_DIR).filter(n => n.startsWith(k + '.') && n.endsWith('.json')).sort();
  while (old.length > DAY_KEEP) { try { fs.unlinkSync(path.join(DAY_DIR, old.shift())); } catch (e) {} }
}
function backup(k, acc, force) {
  if (!acc.data) return;
  daily(k, acc);
  const n = Date.now();
  if (!force && acc.bakAt && n - acc.bakAt < BAK_EVERY) return;
  writeJSON(path.join(BAK_DIR, k + '.' + n + '.json'), { ts: acc.ts, data: acc.data });
  acc.bakAt = n;
  const old = fs.readdirSync(BAK_DIR).filter(f => f.startsWith(k + '.')).sort();
  while (old.length > BAK_KEEP) { try { fs.unlinkSync(path.join(BAK_DIR, old.shift())); } catch (e) {} }
}
function validData(d) {
  if (!d || typeof d !== 'object' || Array.isArray(d)) return null;
  const o = {}; let n = 0, sz = 0;
  for (const k in d) {
    if (!/^ct_[a-z0-9_]{1,30}$/.test(k) || typeof d[k] !== 'string') continue;
    sz += d[k].length; if (sz > MAX_DATA) return null; o[k] = d[k]; n++;
  }
  return n ? o : null;
}
function api(req, res) {
  const J = (code, o) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(o)); };
  if (req.method !== 'POST') return J(405, { ok: false, err: 'metodo' });
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  let size = 0; const parts = [];
  req.on('data', c => { size += c.length; if (size > MAX_BODY) { J(413, { ok: false, err: 'grande' }); req.destroy(); } else parts.push(c); });
  req.on('end', () => {
    if (res.writableEnded) return;
    let b; try { b = JSON.parse(Buffer.concat(parts).toString('utf8')); } catch (e) { return J(400, { ok: false, err: 'json' }); }
    if (!b || typeof b !== 'object') return J(400, { ok: false, err: 'json' });
    try {
      if (req.url === '/api/login') {
        if (tooMany(ip)) return J(429, { ok: false, err: 'Muitas tentativas. Aguarde alguns minutos.' });
        const k = uKey(b.u), p = String(b.p || '');
        if (!k) return J(200, { ok: false, err: 'Usuário: 3 a 16 letras, números ou _' });
        if (p.length < 4 || p.length > 64) return J(200, { ok: false, err: 'Senha: de 4 a 64 caracteres' });
        let acc = readAcc(k), created = false;
        if (!acc) {
          const salt = crypto.randomBytes(16).toString('hex');
          acc = { u: String(b.u).trim(), salt, pw: pwHash(p, salt), tokens: [], ts: 0, data: null, created: Date.now() }; created = true;
        } else if (!same(acc.pw, pwHash(p, acc.salt))) { failed(ip); return J(200, { ok: false, err: 'Senha incorreta' }); }
        const t = crypto.randomBytes(24).toString('hex');
        acc.tokens.push(sha(t)); if (acc.tokens.length > 10) acc.tokens.shift();
        writeJSON(accFile(k), acc);
        return J(200, { ok: true, t, u: acc.u, created, has: !!acc.data, ts: acc.ts || 0 });
      }
      if (req.url === '/api/auto') { // salvamento sem conta: cada aparelho tem um id aleatório
        const id = String(b.id || '');
        if (!/^[a-f0-9]{32}$/.test(id)) return J(200, { ok: false, err: 'id' });
        const k = 'dev-' + id;
        let acc = readAcc(k);
        if (b.data === undefined) {
          if (!acc && fs.existsSync(accFile(k))) return J(500, { ok: false, err: 'arquivo' });
          return J(200, { ok: true, data: (acc && acc.data) || null });
        }
        const d = validData(b.data);
        if (!d) return J(200, { ok: false, err: 'dados' });
        // arquivo existe mas esta ilegivel: nao sobrescrever o progresso
        if (!acc && fs.existsSync(accFile(k))) return J(500, { ok: false, err: 'arquivo' });
        acc = acc || { data: null, ts: 0 };
        backup(k, acc, false);
        acc.data = d; acc.ts = Date.now();
        writeJSON(accFile(k), acc);
        return J(200, { ok: true });
      }
      const a = auth(b);
      if (!a) return J(200, { ok: false, auth: true, err: 'Sessão inválida. Entre novamente.' });
      if (req.url === '/api/load') return J(200, { ok: true, ts: a.acc.ts || 0, data: a.acc.data || null });
      if (req.url === '/api/save') {
        const d = validData(b.data);
        if (!d) return J(200, { ok: false, err: 'dados' });
        if ((a.acc.ts || 0) !== (+b.base || 0)) return J(409, { ok: false, conflict: true, ts: a.acc.ts || 0 });
        backup(a.k, a.acc, !!b.bak);
        a.acc.data = d; a.acc.ts = Date.now();
        writeJSON(accFile(a.k), a.acc);
        return J(200, { ok: true, ts: a.acc.ts });
      }
      return J(404, { ok: false });
    } catch (e) { console.error('api', e); return J(500, { ok: false, err: 'erro no servidor' }); }
  });
}

/* pagina do jogo em memoria, comprimida; recarrega sozinha quando o arquivo muda */
const zlib = require('zlib');
const PAGES = {};
function loadPage(f, cb) {
  const file = path.join(__dirname, f);
  fs.stat(file, (e, st) => {
    if (e) return cb(e);
    const key = st.mtimeMs + '-' + st.size;
    if (PAGES[f] && PAGES[f].key === key) return cb(null, PAGES[f]);
    fs.readFile(file, (e2, raw) => {
      if (e2) return cb(e2);
      PAGES[f] = { key, raw, gz: zlib.gzipSync(raw), tag: 'W/"' + key + '"' };
      cb(null, PAGES[f]);
    });
  });
}

const server = http.createServer((req, res) => {
  if (req.url.startsWith('/api/')) return api(req, res);
  const f = FILES[req.url.split('?')[0]];
  if (!f) { res.writeHead(404); return res.end('404'); }
  loadPage(f, (e, page) => {
    if (e) { res.writeHead(500); return res.end('erro'); }
    const head = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: page.tag, Vary: 'Accept-Encoding' };
    // o navegador ja tem esta versao: nao envia de novo
    if (req.headers['if-none-match'] === page.tag) { res.writeHead(304, head); return res.end(); }
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    if (gz) head['Content-Encoding'] = 'gzip';
    res.writeHead(200, head);
    res.end(gz ? page.gz : page.raw);
  });
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

let nextId = 1, nextCar = 0;
const players = new Map();   // id -> p (conectados)
const sessions = new Map();  // token -> id (reconexão)
const cars = {};             // cid -> { o, x, z, h, w, mod }
const dead = new Set();
const deadK = {};            // cid -> modelo do carro destruido (o cliente confere antes de remover)
const slots = new Array(SLOTS).fill(null);

const num = (v, d = 0) => (typeof v === 'number' && isFinite(v) ? v : d);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const all = (o, except) => { const m = JSON.stringify(o); players.forEach(p => { if (p.joined && p.id !== except && p.ws.readyState === 1) p.ws.send(m); }); };
const everyone = o => { const m = JSON.stringify(o); players.forEach(p => { if (p.ws.readyState === 1) p.ws.send(m); }); };
const pub = p => ({ id: p.id, name: p.name, w: p.w, x: p.x, z: p.z, f: p.f, v: p.v, j: p.j, s: p.s, l: p.l, car: p.car, ride: p.ride || 0 });
const cleanMod = m => m ? { col: m.col == null ? null : num(m.col) | 0, ex: num(m.ex) | 0, et: num(m.et) | 0, wg: num(m.wg) | 0, sun: num(m.sun) | 0, rb: num(m.rb) | 0, cv: num(m.cv) | 0, mt: num(m.mt) | 0, pn: num(m.pn) | 0, wh: num(m.wh) | 0, hl: num(m.hl) | 0, gl: num(m.gl) | 0, bk: num(m.bk) | 0, hd: num(m.hd) | 0 } : null;
const cleanCar = c => c && typeof c.k === 'string' ? { k: c.k.slice(0, 24), col: num(c.col) | 0, cid: Number.isInteger(c.cid) ? c.cid : -1, mod: cleanMod(c.mod) } : null;

const parkOf = st => st && { x: st.x, z: st.z, h: st.h, w: st.w, mod: st.mod, k: st.k, col: st.col };
const hereJoined = id => { const q = players.get(id); return !!(q && q.joined); };

/* ---- carona ---- */
const SEATS = 3;
const ridersOf = id => { let n = 0; players.forEach(q => { if (q.ride === id) n++; }); return n; };
function endRide(q) { if (!q.ride) return; q.ride = 0; all({ t: 'rd', id: q.id, drv: 0 }); }
function endRides(drv) { players.forEach(q => { if (q.ride === drv) endRide(q); }); }
const canRide = (d, q) => !!(d && q && d !== q && d.joined && q.joined && d.car && !d.ride && !q.car && !q.ride && !ridersOf(q.id) && d.w === q.w && Math.hypot(d.x - q.x, d.z - q.z) < 14 && ridersOf(d.id) < SEATS);

function releaseCar(p, park) {
  endRides(p.id);
  const c = p.car; if (!c) return;
  let out = null;
  if (c.cid >= 0) {
    const st = cars[c.cid];
    if (st && st.o === p.id) {
      cars[c.cid] = { o: 0, x: park ? park.x : p.x, z: park ? park.z : p.z, h: park ? park.h : p.f, w: park ? park.w : p.w,
        mod: park ? cleanMod(park.mod) || c.mod : c.mod, k: c.k, col: c.col, ow: st.ow || 0, bought: !!st.bought };
      out = cars[c.cid];
      // carro "dinamico" cujo dono ja saiu do mundo: remove de vez
      if ((c.cid >= DYN || out.bought) && out.ow && !hereJoined(out.ow)) { delete cars[c.cid]; out = null; if (c.cid >= DYN) all({ t: 'dd', cid: c.cid }, p.id); else all({ t: 'cd', cid: c.cid, k: c.k }, p.id); }
    } else if (st && st.o === 0) out = st;
  }
  all({ t: 'cx', id: p.id, cid: c.cid, park: parkOf(out) }, p.id);
  p.car = null;
}

// remove os carros dinamicos (parados) de um jogador que saiu do mundo
function purgeDyn(pid) {
  for (const k in cars) {
    const cid = +k, st = cars[k];
    if (st.ow === pid && !st.o && (cid >= DYN || st.bought)) {
      delete cars[k];
      // carro comprado (id fixo) passa a existir so no save do dono: some para os outros quando ele sai
      if (cid >= DYN) all({ t: 'dd', cid }); else all({ t: 'cd', cid, k: st.k });
    }
  }
}

function takeCar(p, c, buy, slot) {
  if (c.cid >= 0) {
    const st = cars[c.cid];
    if ((st && st.o && st.o !== p.id) || dead.has(c.cid) || (buy && st)) {
      send(p.ws, { t: 'deny', cid: c.cid, buy: !!buy }); return false;
    }
    cars[c.cid] = { o: p.id, x: p.x, z: p.z, h: p.f, w: p.w, mod: c.mod, k: c.k, col: c.col, ow: (st && st.ow) || (c.cid >= DYN || buy ? p.id : 0), bought: !!buy || !!(st && st.bought) };
    // Estoque infinito: o carro original da vitrine só pode ser vendido uma vez (o servidor decide),
    // e cada cliente repõe um exemplar novo na própria vitrine assim que o comprado sai da vaga.
    // Por isso não há mais reposição temporizada ('rs'): as vagas ficam sempre null.
    if (buy && slot >= 0 && slot < SLOTS) slots[slot] = null;
  }
  p.car = c;
  all({ t: 'co', id: p.id, car: c }, p.id);
  return true;
}

function drop(p) {
  if (!players.has(p.id)) return;
  if (p.joined) { endRide(p); releaseCar(p, null); p.joined = false; purgeDyn(p.id); all({ t: 'l', id: p.id }, p.id); }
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
        send(ws, { t: 'welcome', cars, slots, dead: [...dead], deadK, n: players.size, p: list });
        if (c) takeCar(p, c, !!m.buy, num(m.slot, -1) | 0);
        all({ t: 'j', p: pub(p) }, p.id);
        break;
      }
      case 'u': {
        if (!p.joined) break;
        const n = Date.now(); if (n - p.last < 30) break; p.last = n;
        p.x = num(m.x); p.z = num(m.z); p.f = num(m.f); p.v = num(m.v); p.j = num(m.j); p.s = num(m.s); p.l = num(m.l) | 0; p.w = m.w === 2 ? 2 : 1;
        if (p.ride) { const d = players.get(p.ride); if (!d || d.w !== p.w) endRide(p); }
        if (p.car && p.car.cid >= 0 && cars[p.car.cid] && cars[p.car.cid].o === p.id) { const c = cars[p.car.cid]; c.x = p.x; c.z = p.z; c.h = p.f; c.w = p.w; }
        break;
      }
      case 'c': {
        if (!p.joined) break;
        if (m.dead) {
          const cid = num(m.cid, -1) | 0;
          if (p.car && p.car.cid === cid) { p.car = null; endRides(p.id); }
          if (cid >= 0) {
            const k = typeof m.k === 'string' ? m.k.slice(0, 24) : '';
            delete cars[cid]; all({ t: 'cd', cid, k }, p.id);
            if (cid < DYN) { dead.add(cid); deadK[cid] = k; if (m.rs) setTimeout(() => { dead.delete(cid); delete deadK[cid]; everyone({ t: 'cr', cid }); }, REVIVE); }
          }
        } else if (m.park) {
          releaseCar(p, { x: num(m.park.x), z: num(m.park.z), h: num(m.park.h), w: m.park.w === 2 ? 2 : 1, mod: m.park.mod });
        } else if (m.pub) {
          // carro proprio parado (sem o dono dentro): publica para os outros jogadores verem
          const c = cleanCar(m.pub), q = m.pub;
          if (!c || c.cid < DYN) break;
          const st = cars[c.cid];
          if (st && (st.o || (st.ow && st.ow !== p.id))) break;
          if (!st) { let n = 0; for (const k in cars) if (cars[k].ow === p.id && +k >= DYN) n++; if (n >= 48) break; }
          cars[c.cid] = { o: 0, x: num(q.x), z: num(q.z), h: num(q.h), w: q.w === 2 ? 2 : 1, mod: c.mod, k: c.k, col: c.col, ow: p.id, bought: false };
          all({ t: 'cp', cid: c.cid, park: parkOf(cars[c.cid]) }, p.id);
        } else if (m.car) {
          const c = cleanCar(m.car);
          if (!c) break;
          if (p.car && p.car.cid === c.cid && (c.cid >= 0 || p.car.k === c.k)) { p.car = c; if (cars[c.cid]) { cars[c.cid].mod = c.mod; cars[c.cid].col = c.col; } all({ t: 'co', id: p.id, car: c }, p.id); }
          else { if (p.car) releaseCar(p, null); takeCar(p, c, !!m.buy, num(m.slot, -1) | 0); }
        }
        break;
      }
      case 'x': if (p.joined) all({ t: 'x', id: p.id }, p.id); break;
      case 'ri': { // motorista convida
        const q = players.get(num(m.to));
        if (!canRide(p, q)) { send(ws, { t: 'rno', why: 'Não dá para convidar agora' }); break; }
        q.inv = { from: p.id, at: Date.now() };
        send(q.ws, { t: 'ri', from: p.id, name: p.name });
        break;
      }
      case 'ra': { // convidado responde
        const inv = p.inv; p.inv = null;
        if (!inv || inv.from !== num(m.from) || Date.now() - inv.at > 20000) break;
        const d = players.get(inv.from);
        if (!d) break;
        if (!m.ok) { send(d.ws, { t: 'rno', why: p.name + ' recusou a carona' }); break; }
        if (!canRide(d, p)) { send(ws, { t: 'rno', why: 'A carona não está mais disponível' }); break; }
        p.ride = d.id; all({ t: 'rd', id: p.id, drv: d.id });
        break;
      }
      case 'ii': { // dono convida outro jogador para a ilha
        const q = players.get(num(m.to));
        if (!q || q === p || !q.joined || !p.joined || !/^i\d$/.test(String(m.isl))) break;
        q.islInv = { from: p.id, isl: m.isl, at: Date.now() };
        send(q.ws, { t: 'ii', from: p.id, name: p.name, isl: m.isl, nm: String(m.nm || '').slice(0, 30) });
        break;
      }
      case 'ia': { // convidado responde (só vale se o convite existiu)
        const inv = p.islInv; p.islInv = null;
        if (!inv || inv.from !== num(m.to) || inv.isl !== m.isl || Date.now() - inv.at > 40000) break;
        const d = players.get(inv.from);
        if (d) send(d.ws, { t: 'ia', from: p.id, name: p.name, isl: inv.isl, ok: !!m.ok });
        break;
      }
      case 'rx': endRide(p); break;
      case 'leave': drop2(p); break;
    }
  });
  function drop2(q) { if (q.joined) { endRide(q); releaseCar(q, null); q.joined = false; purgeDyn(q.id); all({ t: 'l', id: q.id }, q.id); } }
  ws.on('close', () => { if (p) { drop(p); sessions.delete(p.tk); } });
  ws.on('error', () => {});
});

setInterval(() => {
  const d = []; players.forEach(p => { if (p.joined) d.push([p.id, p.x, p.z, p.f, p.v, p.j, p.s, p.l, p.w]); });
  if (d.length > 1) all({ t: 's', d });
}, TICK);

setInterval(() => wss.clients.forEach(ws => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); }), 15000);

server.listen(PORT, () => console.log('Carr Tuner rodando em http://localhost:' + PORT + ' · dados em ' + DATA));
