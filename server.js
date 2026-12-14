// Carr Tunner 2.0 - servidor multiplayer. Uso: npm install && npm start  (http://localhost:3000)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX_PLAYERS = 40, TICK = 50, LIM = 440; // LIM: borda do mapa (cliente usa 420)
const DB_FILE = path.join(process.env.DATA_DIR || __dirname, 'data', 'db.json');

// ---------- catálogo (mesma ordem de CARS no cliente) ----------
const PRICE = [12000, 16000, 18000, 19000, 26000, 14000, 24000, 22000, 30000, 42000, 38000, 65000];
const CV = [65, 92, 101, 103, 104, 70, 104, 107, 140, 193, 95, 184];
const vmax = m => 6.3 * Math.cbrt(CV[m]) * 1.18 * 1.2 + 4; // m/s, com folga p/ latência

// ---------- banco de dados (JSON em disco, escrita atômica) ----------
let db = { users: {}, nextCar: 1 };
try { db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch {}
{ // sanidade: remove carros com id repetido, garante nextCar único e mantém posições dentro do mapa
  const seen = new Set(); let top = 0; const cl = v => Math.min(LIM, Math.max(-LIM, +v || 0));
  for (const u of Object.values(db.users || {})) {
    u.cars = (u.cars || []).filter(k => k && !seen.has(k.id) && seen.add(k.id));
    for (const k of u.cars) { top = Math.max(top, k.id | 0); k.x = cl(k.x); k.z = cl(k.z); }
    u.x = cl(u.x); u.z = cl(u.z);
  }
  if (!(db.nextCar > top)) db.nextCar = top + 1;
}
let dirty = false;
const save = () => { dirty = true; };
function flush() {
  if (!dirty) return; dirty = false;
  fs.mkdirSync(path.dirname(DB_FILE), { recursive: true });
  fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(db));
  fs.renameSync(DB_FILE + '.tmp', DB_FILE);
}
setInterval(flush, 3000);

// ---------- contas ----------
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const hashPw = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
function login(msg) {
  if (msg.token) {
    const h = sha(String(msg.token));
    for (const u of Object.values(db.users)) if (u.tok.includes(h)) return { u };
    return { err: 'Sessão expirada. Entre novamente.' };
  }
  const name = String(msg.user || '').trim(), key = name.toLowerCase(), pass = String(msg.pass || '');
  if (!/^[\p{L}\p{N}_]{3,16}$/u.test(name)) return { err: 'Usuário: 3 a 16 letras/números.' };
  if (pass.length < 4 || pass.length > 64) return { err: 'Senha: mínimo 4 caracteres.' };
  let u = db.users[key];
  if (!u) {
    const salt = crypto.randomBytes(16).toString('hex');
    u = db.users[key] = { name, salt, hash: hashPw(pass, salt), tok: [], money: 15000, x: 0, z: 10, a: 0, cars: [] };
  } else if (!crypto.timingSafeEqual(Buffer.from(hashPw(pass, u.salt)), Buffer.from(u.hash))) return { err: 'Senha incorreta.' };
  return { u };
}

// ---------- mundo ----------
const world = new Map(); // id -> conn (jogadores dentro da cidade)
let nextId = 1;
const now = () => Number(process.hrtime.bigint() / 1000000n) / 1000;
const num = (v, a, b, d = 0) => (Number.isFinite(+v) ? Math.min(b, Math.max(a, +v)) : d);
const carPub = (c, o) => ({ id: c.id, o, m: c.m, x: c.x, z: c.z, h: c.h, pc: c.pc, rc: c.rc, sk: c.sk, ex: c.ex, rb: c.rb, wr: c.wr, fu: c.fu });
const pub = c => ({ id: c.id, n: c.u.name, x: c.x, z: c.z, a: c.a, v: c.v, c: c.car });
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const bcast = (o, except) => { const s = JSON.stringify(o); for (const c of world.values()) if (c !== except && c.ws.readyState === 1) c.ws.send(s); };

function spot() { // vaga livre perto da concessionária
  const all = [...world.values()].flatMap(c => c.u.cars);
  for (let k = 0; k < 48; k++) {
    const x = -24 + (k % 6) * 9, z = 14 + Math.floor(k / 6) * 8;
    if (!all.some(c => Math.hypot(c.x - x, c.z - z) < 5)) return [x, z];
  }
  return [-24, 14];
}
function enter(c) {
  const u = c.u;
  c.id = nextId++; c.x = u.x; c.z = u.z; c.a = u.a; c.v = 0; c.car = 0; c.t = now(); c.earnT = 0; c.earnSum = 0;
  world.set(c.id, c);
  send(c.ws, {
    t: 'welcome', id: c.id, st: now(), prices: PRICE,
    me: { name: u.name, money: u.money, x: c.x, z: c.z, a: c.a }, cars: u.cars,
    others: [...world.values()].filter(o => o !== c).map(pub),
    ocars: [...world.values()].filter(o => o !== c).flatMap(o => o.u.cars.map(k => carPub(k, o.id)))
  });
  bcast({ t: 'join', p: pub(c), cars: u.cars.map(k => carPub(k, c.id)) }, c);
}
function exitWorld(c) {
  if (!world.delete(c.id)) return;
  const u = c.u, car = u.cars.find(k => k.id === c.car);
  if (car) { u.x = car.x + 3; u.z = car.z; } else { u.x = c.x; u.z = c.z; }
  u.a = c.a; c.car = 0; save();
  bcast({ t: 'leave', id: c.id });
}

function onMsg(c, m) {
  const u = c.u, p = c.id && world.has(c.id);
  switch (m.t) {
    case 'play': if (p) exitWorld(c); enter(c); break;
    case 'leave': if (p) exitWorld(c); break;
    case 's': { // estado do jogador (a pé ou dirigindo) - validado contra velocidade máxima
      if (!p) return;
      const t = now(), dt = Math.min(1.5, Math.max(0.05, t - c.t));
      const car = m.c ? u.cars.find(k => k.id === m.c) : null;
      const x = num(m.x, -LIM, LIM), z = num(m.z, -LIM, LIM);
      const sw = (car ? car.id : 0) !== c.car; // entrando/saindo do carro: folga extra
      const lim = (car ? vmax(car.m) : 9) * dt + 3 + (sw ? 8 : 0);
      if (m.c && !car) return;
      if (Math.hypot(x - c.x, z - c.z) > lim) { // teleporte/speedhack: devolve o cliente
        if (t - (c.corrT || 0) > 0.3) { c.corrT = t; send(c.ws, { t: 'corr', x: c.x, z: c.z, a: c.a }); }
        return;
      }
      c.t = t; // só avança o relógio em estados aceitos (evita rejeitar em rajadas)
      const wasCar = c.car ? u.cars.find(k => k.id === c.car) : null;
      c.x = x; c.z = z; c.a = num(m.a, -10, 10); c.v = num(m.v, -60, 60); c.car = car ? car.id : 0;
      if (car) { car.x = x; car.z = z; car.h = c.a; car.fu = num(m.f, 0, 1, 1); save(); }
      if (wasCar && wasCar !== car) bcast({ t: 'car', c: carPub(wasCar, c.id) }); // estacionou
      break;
    }
    case 'buy': {
      const k = m.m | 0;
      if (!p || !(k >= 0 && k < PRICE.length)) return;
      if (now() - (c.buyT || 0) < 1) return; // anti clique duplo
      c.buyT = now();
      if (u.money < PRICE[k]) return send(c.ws, { t: 'msg', s: 'Dinheiro insuficiente!', money: u.money });
      if (u.cars.length >= 24) return send(c.ws, { t: 'msg', s: 'Garagem cheia (24 carros).' });
      if (Math.hypot(c.x - (-21 + (k % 6) * 8.4), c.z - (-6 - Math.floor(k / 6) * 12)) > 9) return send(c.ws, { t: 'msg', s: 'Chegue perto do carro para comprar.' });
      u.money -= PRICE[k];
      const [x, z] = spot(), car = { id: db.nextCar++, m: k, x, z, h: 0, fu: 1, pc: null, rc: null, sk: 0, ex: 0, rb: 0, wr: 0 };
      u.cars.push(car); save();
      send(c.ws, { t: 'bought', car, money: u.money });
      bcast({ t: 'car', c: carPub(car, c.id) }, c);
      break;
    }
    case 'tune': { // aplica peças; o custo (d) é limitado ao saldo
      const car = u.cars.find(k => k.id === m.c), d = num(m.d, 0, 20000), k = m.k || {};
      if (!p || !car || u.money < d) return send(c.ws, { t: 'money', v: u.money });
      u.money -= d;
      car.pc = num(k.pc, 0, 0xffffff, null); car.rc = num(k.rc, 0, 0xffffff, null);
      car.sk = num(k.sk, 0, 4) | 0; car.ex = num(k.ex, 0, 4) | 0; car.rb = num(k.rb, 0, 4) | 0; car.wr = num(k.wr, 0, 99) | 0;
      save(); send(c.ws, { t: 'money', v: u.money });
      bcast({ t: 'car', c: carPub(car, c.id) }, c);
      break;
    }
    case 'm': { // ganhos (corridas/entregas) e gastos (combustível); ganhos têm teto e intervalo mínimo
      if (!p) return;
      let d = Math.round(num(m.d, -1e6, 1e6));
      if (d > 0) { // teto por evento (R$ 1.000) e por janela de 2 s (R$ 1.200)
        const t = now();
        if (t - c.earnT > 2) { c.earnT = t; c.earnSum = 0; }
        if (d > 1000 || c.earnSum + d > 1200) d = 0; else c.earnSum += d;
      }
      u.money = Math.max(0, u.money + (d < 0 ? Math.max(d, -u.money) : d)); save();
      send(c.ws, { t: 'money', v: u.money });
      break;
    }
  }
}

// ---------- servidor HTTP + WebSocket ----------
const server = http.createServer((req, res) => {
  const f = path.join(__dirname, 'index.html');
  if (req.url.split('?')[0] === '/' && fs.existsSync(f)) { res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); fs.createReadStream(f).pipe(res); }
  else { res.writeHead(404); res.end('Not found'); }
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });
wss.on('connection', ws => {
  const c = { ws, u: null, id: 0 }; ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'auth') {
      if (c.u) return;
      const r = login(m);
      if (r.err) return send(ws, { t: 'auth', ok: 0, err: r.err });
      for (const o of world.values()) if (o.u === r.u) { send(o.ws, { t: 'kick' }); exitWorld(o); o.ws.close(); } // 1 sessão por conta
      if (world.size >= MAX_PLAYERS) return send(ws, { t: 'auth', ok: 0, err: 'Servidor cheio.' });
      c.u = r.u;
      const tok = crypto.randomBytes(24).toString('hex');
      r.u.tok = [...r.u.tok.slice(-4), sha(tok)]; save();
      return send(ws, { t: 'auth', ok: 1, token: tok, name: r.u.name, money: r.u.money });
    }
    if (c.u) onMsg(c, m);
  });
  ws.on('close', () => { if (c.u) exitWorld(c); });
});
setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; w.ping(); }), 30000);

// snapshots a 20 Hz: posição de todos os jogadores/veículos em movimento
setInterval(() => {
  if (world.size < 2) return;
  const k = now(), all = [...world.values()].map(c => [c.id, +c.x.toFixed(2), +c.z.toFixed(2), +c.a.toFixed(3), +c.v.toFixed(2), c.car]);
  for (const c of world.values()) send(c.ws, { t: 'S', k, p: all.filter(e => e[0] !== c.id) });
}, TICK);

const bye = () => { for (const c of [...world.values()]) exitWorld(c); flush(); process.exit(0); };
process.on('SIGINT', bye); process.on('SIGTERM', bye);
server.listen(PORT, () => console.log('Carr Tunner online em http://localhost:' + PORT));
