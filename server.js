// Carr Tunner 2.0 - servidor multiplayer. Uso: npm install && npm start  (http://localhost:3000)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX_PLAYERS = 40, TICK = 50, LIM = 440; // LIM: borda do mapa (cliente usa 420)
const DB_FILE = path.join(process.env.DATA_DIR || __dirname, 'data', 'db.json');

// ---------- catálogo (mesma ordem de CARS no cliente) ----------
const PRICE = [12000, 16000, 18000, 19000, 26000, 14000, 24000, 22000, 30000, 42000, 38000, 65000];
const CV = [65, 92, 101, 103, 104, 70, 104, 107, 140, 193, 95, 184];
const KMH = [150, 170, 175, 175, 175, 160, 180, 180, 205, 235, 150, 235]; // velocidade máxima real (km/h), mesma ordem de CARS
const vmax = m => KMH[m] / 3.6 * 1.18 * 1.22 * 1.1 + 4; // m/s, com tuning máximo e folga p/ latência

// ---------- banco de dados (JSON em disco, escrita atômica) ----------
let db = { users: {}, nextCar: 1 };
if (fs.existsSync(DB_FILE)) {
  try { db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); }
  catch (e) { // arquivo estragado: guarda uma cópia em vez de sobrescrever
    fs.copyFileSync(DB_FILE, DB_FILE + '.corrompido-' + Date.now());
    console.error('db.json ilegível, cópia guardada:', e.message);
  }
}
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

// ---------- trabalho: transportador de móveis ----------
const MVD = [105, 35], MVE = [-105, -175], MV_PAY = 1000, MV_MAX = 10, MV_WIN = 20 * 60 * 1000; // 10 viagens por 20 min
function mvQuota(u) {
  const t = Date.now(); u.mv = (u.mv || []).filter(x => t - x < MV_WIN);
  return { used: u.mv.length, wait: u.mv.length >= MV_MAX ? Math.ceil((u.mv[0] + MV_WIN - t) / 60000) : 0 };
}

// ---------- trabalho: coletor de lixo ----------
const GD = [-175, 35], GTK = [-175, 23], G_PAY = 1200, G_N = 6;
const snapSt = v => (Math.round(v / 70 - 0.5) + 0.5) * 70;
function gBags() { // sacos sobre as ruas, num raio de ~140 m do ponto de coleta
  const out = [], rnd = () => Math.random() * 2 - 1;
  for (let i = 0; i < G_N; i++) for (let t = 0; t < 40; t++) {
    let x = GD[0] + rnd() * 140, z = GD[1] + rnd() * 140;
    if (Math.abs(x - snapSt(x)) < Math.abs(z - snapSt(z))) x = snapSt(x) + rnd() * 5; else z = snapSt(z) + rnd() * 5;
    x = Math.max(-300, Math.min(300, x)); z = Math.max(-300, Math.min(300, z));
    if (t == 39 || (out.every(b => Math.hypot(b[0] - x, b[1] - z) > 18) && Math.hypot(x - GTK[0], z - GTK[1]) > 20)) { out.push([+x.toFixed(1), +z.toFixed(1)]); break; }
  }
  return out;
}

// casas à venda (mesma ordem de HS no cliente): x, z, preço
const HOUSES = [[70, 70, 30000], [-70, 70, 70000], [0, 140, 150000]];
const houseList = v => [...new Set(Array.isArray(v) ? v : [])].filter(i => Number.isInteger(i) && i >= 0 && i < HOUSES.length);

// ---------- trabalho: bombeiro ----------
const FD = [-70, -56], F_PAY = 600;
function fireSpot(x, z) { // ponto aleatório numa rua, longe do jogador
  for (let t = 0; ; t++) {
    const road = (Math.floor(Math.random() * 6) - 3 + 0.5) * 70, along = Math.round(Math.random() * 440 - 220);
    const p = Math.random() < 0.5 ? [road, along] : [along, road];
    if (t > 30 || Math.hypot(p[0] - x, p[1] - z) > 90) return p;
  }
}
function newFire(c, pay) { const [x, z] = fireSpot(c.x, c.z); c.f = { x, z, t: now() }; send(c.ws, { t: 'fire', x, z, pay }); }

// ---------- progresso (sem conta: cada aparelho tem um código secreto) ----------
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const inRange = (v, a, b, d = 0) => (v !== null && Number.isFinite(+v) ? Math.min(b, Math.max(a, +v)) : d);

// reconstrói o progresso a partir da cópia do aparelho (usado se o servidor perdeu os dados)
function fromCopy(s) {
  const cars = (Array.isArray(s.cars) ? s.cars : []).slice(0, 24)
    .filter(k => k && Number.isInteger(k.m) && k.m >= 0 && k.m < PRICE.length)
    .map(k => ({
      id: db.nextCar++, m: k.m, x: inRange(k.x, -LIM, LIM), z: inRange(k.z, -LIM, LIM), h: inRange(k.h, -7, 7), fu: inRange(k.fu, 0, 1, 1),
      pc: inRange(k.pc, 0, 0xffffff, null), rc: inRange(k.rc, 0, 0xffffff, null),
      sk: inRange(k.sk, 0, 9) | 0, ex: inRange(k.ex, 0, 4) | 0, rb: inRange(k.rb, 0, 4) | 0, wr: inRange(k.wr, 0, 99) | 0, wm: inRange(k.wm, 0, 8) | 0,
      mt: inRange(k.mt, 0, 3) | 0, ne: inRange(k.ne, 0, 7) | 0, vd: inRange(k.vd, 0, 4) | 0, fr: inRange(k.fr, 0, 6) | 0, br: inRange(k.br, 0, 3) | 0, pn: inRange(k.pn, 0, 3) | 0
    }));
  return {
    money: Math.round(inRange(s.money, 0, 1e9, 15000)), x: inRange(s.x, -LIM, LIM), z: inRange(s.z, -LIM, LIM, 10), a: inRange(s.a, -7, 7),
    cars, houses: houseList(s.houses), mv: (Array.isArray(s.mv) ? s.mv : []).filter(Number.isFinite).slice(-10), rev: inRange(s.rev, 0, Date.now(), 0)
  };
}
function login(msg) {
  const id = String(msg.id || '');
  if (!/^[0-9a-f]{32,64}$/.test(id)) return { err: 'Atualize a página para jogar.' };
  const key = 'dev:' + sha(id), copy = msg.save && typeof msg.save === 'object' ? msg.save : null;
  let u = db.users[key];
  if (!u && msg.old) { // quem tinha conta: traz o progresso antigo para o aparelho
    const h = sha(String(msg.old)), found = Object.entries(db.users).find(([, v]) => (v.tok || []).includes(h));
    if (found) { u = db.users[key] = found[1]; delete db.users[found[0]]; }
  }
  if (copy && (!u || +copy.rev > (u.rev || 0))) u = db.users[key] = fromCopy(copy); // servidor sem dados ou atrasado
  if (!u) u = db.users[key] = { money: 15000, x: 0, z: 10, a: 0, cars: [], rev: 0 };
  u.name = u.name || 'Piloto ' + sha(id).slice(0, 4).toUpperCase();
  save();
  return { u };
}

// manda ao aparelho a cópia atualizada do progresso, só quando algo mudou
function sync(c) {
  const u = c.u, car = u.cars.find(k => k.id === c.car);
  u.x = car ? Math.min(LIM, car.x + 3) : c.x; u.z = car ? car.z : c.z; u.a = c.a;
  const data = { money: u.money, x: u.x, z: u.z, a: u.a, cars: u.cars, houses: u.houses || [], mv: u.mv || [] };
  const s = JSON.stringify(data);
  if (s === c.last) return;
  c.last = s; u.rev = Math.max(Date.now(), (u.rev || 0) + 1); save();
  send(c.ws, { t: 'save', data: { ...data, rev: u.rev } });
}

// ---------- mundo ----------
const world = new Map(); // id -> conn (jogadores dentro da cidade)
let nextId = 1;
const now = () => Number(process.hrtime.bigint() / 1000000n) / 1000;
const num = (v, a, b, d = 0) => (Number.isFinite(+v) ? Math.min(b, Math.max(a, +v)) : d);
const carPub = (c, o) => ({ id: c.id, o, m: c.m, x: c.x, z: c.z, h: c.h, pc: c.pc, rc: c.rc, sk: c.sk, ex: c.ex, rb: c.rb, wr: c.wr, wm: c.wm | 0, mt: c.mt | 0, ne: c.ne | 0, vd: c.vd | 0, fr: c.fr | 0, br: c.br | 0, pn: c.pn | 0, fu: c.fu });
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
  world.set(c.id, c); c.last = null;
  send(c.ws, {
    t: 'welcome', id: c.id, st: now(), prices: PRICE,
    me: { name: u.name, money: u.money, x: c.x, z: c.z, a: c.a, houses: u.houses || [] }, cars: u.cars,
    others: [...world.values()].filter(o => o !== c).map(pub),
    ocars: [...world.values()].filter(o => o !== c).flatMap(o => o.u.cars.map(k => carPub(k, o.id)))
  });
  bcast({ t: 'join', p: pub(c), cars: u.cars.map(k => carPub(k, c.id)) }, c);
  sync(c);
}
function exitWorld(c) {
  if (!world.delete(c.id)) return;
  sync(c); c.car = 0; c.f = null; save();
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
      c.x = x; c.z = z; c.a = Number.isFinite(+m.a) ? +m.a - 2 * Math.PI * Math.round(+m.a / (2 * Math.PI)) : c.a; c.v = num(m.v, -60, 60); c.car = car ? car.id : 0;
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
      const [x, z] = spot(), car = { id: db.nextCar++, m: k, x, z, h: 0, fu: 1, pc: null, rc: null, sk: 0, ex: 0, rb: 0, wr: 0, wm: 0 };
      u.cars.push(car); save();
      send(c.ws, { t: 'bought', car, money: u.money });
      bcast({ t: 'car', c: carPub(car, c.id) }, c);
      break;
    }
    case 'house': {
      const i = m.h, h = HOUSES[i];
      if (!p || !Number.isInteger(i) || !h || (u.houses || []).includes(i)) return;
      if (Math.hypot(c.x - h[0], c.z - (h[1] - 12)) > 22) return send(c.ws, { t: 'msg', s: 'Chegue perto da casa para comprar.' });
      if (u.money < h[2]) return send(c.ws, { t: 'msg', s: 'Dinheiro insuficiente!', money: u.money });
      u.money -= h[2]; u.houses = [...(u.houses || []), i]; save();
      send(c.ws, { t: 'house', money: u.money, houses: u.houses });
      break;
    }
    case 'fs': {
      if (!p || Math.hypot(c.x - FD[0], c.z - FD[1]) > 25) return send(c.ws, { t: 'msg', s: 'Vá até o Corpo de Bombeiros.' });
      c.g = null; c.mv = 0; newFire(c, 0);
      break;
    }
    case 'fc': c.f = null; break;
    case 'fp': { // fogo apagado: confere distância e tempo mínimo, paga e manda o próximo
      if (!p || !c.f || now() - c.f.t < 5) return;
      if (Math.hypot(c.x - c.f.x, c.z - c.f.z) > 18) return send(c.ws, { t: 'msg', s: 'Chegue perto do fogo.' });
      u.money += F_PAY; save(); send(c.ws, { t: 'money', v: u.money }); newFire(c, F_PAY);
      break;
    }
    case 'tune': { // aplica peças; o custo (d) é limitado ao saldo
      const car = u.cars.find(k => k.id === m.c), d = num(m.d, 0, 60000), k = m.k || {};
      if (!p || !car) return send(c.ws, { t: 'money', v: u.money });
      u.money -= Math.min(d, u.money); // saldo do cliente pode divergir (ganhos limitados): nunca descartar a compra
      car.pc = num(k.pc, 0, 0xffffff, null); car.rc = num(k.rc, 0, 0xffffff, null);
      car.sk = num(k.sk, 0, 9) | 0; car.ex = num(k.ex, 0, 4) | 0; car.rb = num(k.rb, 0, 4) | 0; car.wr = num(k.wr, 0, 99) | 0; car.wm = num(k.wm, 0, 8) | 0;
      car.mt = num(k.mt, 0, 3) | 0; car.ne = num(k.ne, 0, 7) | 0; car.vd = num(k.vd, 0, 4) | 0; car.fr = num(k.fr, 0, 6) | 0; car.br = num(k.br, 0, 3) | 0; car.pn = num(k.pn, 0, 3) | 0;
      save(); send(c.ws, { t: 'money', v: u.money });
      bcast({ t: 'car', c: carPub(car, c.id) }, c);
      break;
    }
    case 'mvs': { // pegar a carga: dirigindo e perto da transportadora
      if (!p || !c.car) return send(c.ws, { t: 'msg', s: 'Entre em um carro para transportar móveis.' });
      if (Math.hypot(c.x - MVD[0], c.z - MVD[1]) > 25) return send(c.ws, { t: 'msg', s: 'Vá até a transportadora de móveis.' });
      const q = mvQuota(u);
      if (q.wait) return send(c.ws, { t: 'msg', s: 'Limite: ' + MV_MAX + ' mudanças a cada 20 min. Libera em ' + q.wait + ' min.' });
      c.mv = now(); send(c.ws, { t: 'mvs', used: q.used });
      break;
    }
    case 'mvc': c.mv = 0; break;
    case 'mv': { // entregar: paga R$ 1.000 (o servidor paga direto, sem passar pelo teto de ganhos)
      if (!p || !c.mv || !c.car) return;
      if (Math.hypot(c.x - MVE[0], c.z - MVE[1]) > 20) return send(c.ws, { t: 'msg', s: 'Chegue ao ponto de entrega.' });
      if (now() - c.mv < 12) return; // rápido demais para o trajeto
      const q = mvQuota(u);
      if (q.wait) { c.mv = 0; return send(c.ws, { t: 'msg', s: 'Limite de ' + MV_MAX + ' mudanças atingido. Libera em ' + q.wait + ' min.' }); }
      u.mv.push(Date.now()); u.money += MV_PAY; c.mv = 0; save();
      const q2 = mvQuota(u);
      send(c.ws, { t: 'money', v: u.money }); send(c.ws, { t: 'mvd', pay: MV_PAY, used: q2.used, wait: q2.wait });
      break;
    }
    case 'gs': { // iniciar coleta: a pé, perto do ponto de serviço
      if (!p || c.car) return send(c.ws, { t: 'msg', s: 'Desça do carro para coletar lixo.' });
      if (Math.hypot(c.x - GD[0], c.z - GD[1]) > 25) return send(c.ws, { t: 'msg', s: 'Vá até o ponto de coleta de lixo.' });
      c.g = { bags: gBags(), got: new Set(), held: -1, done: 0 };
      send(c.ws, { t: 'gs', bags: c.g.bags });
      break;
    }
    case 'gc': c.g = null; break;
    case 'gp': { // pegar um saco (precisa estar perto dele)
      const g = c.g, i = m.i | 0;
      if (!p || !g || c.car || g.held >= 0 || !(i >= 0 && i < g.bags.length) || g.got.has(i)) return;
      if (Math.hypot(c.x - g.bags[i][0], c.z - g.bags[i][1]) > 7) return send(c.ws, { t: 'msg', s: 'Chegue mais perto do saco.' });
      g.held = i; send(c.ws, { t: 'gp', i });
      break;
    }
    case 'gt': { // jogar no caminhão; ao concluir todos, paga
      const g = c.g;
      if (!p || !g || g.held < 0) return;
      if (Math.hypot(c.x - GTK[0], c.z - GTK[1]) > 12) return send(c.ws, { t: 'msg', s: 'Chegue perto do caminhão.' });
      g.got.add(g.held); g.held = -1; g.done++;
      if (g.done >= g.bags.length) {
        u.money += G_PAY; c.g = null; save();
        send(c.ws, { t: 'money', v: u.money }); send(c.ws, { t: 'gd', pay: G_PAY });
      } else send(c.ws, { t: 'gt', n: g.done, of: g.bags.length });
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
const wss = new WebSocketServer({ server, maxPayload: 16384 });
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
      for (const o of world.values()) if (o.u === r.u) { send(o.ws, { t: 'kick' }); exitWorld(o); o.ws.close(); } // 1 sessão por aparelho
      if (world.size >= MAX_PLAYERS) return send(ws, { t: 'auth', ok: 0, err: 'Servidor cheio.' });
      c.u = r.u;
      return send(ws, { t: 'auth', ok: 1 });
    }
    if (!c.u) return;
    onMsg(c, m);
    if (m.t !== 's' && world.has(c.id)) sync(c); // compra, tuning, pagamento: salva na hora
  });
  ws.on('close', () => { if (c.u) exitWorld(c); });
});
setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; w.ping(); }), 30000);

// posição salva a cada 1 s
setInterval(() => { for (const c of world.values()) sync(c); }, 1000);

// snapshots a 20 Hz: posição de todos os jogadores/veículos em movimento
setInterval(() => {
  if (world.size < 2) return;
  const k = now(), all = [...world.values()].map(c => [c.id, +c.x.toFixed(2), +c.z.toFixed(2), +c.a.toFixed(3), +c.v.toFixed(2), c.car]);
  for (const c of world.values()) send(c.ws, { t: 'S', k, p: all.filter(e => e[0] !== c.id) });
}, TICK);

const bye = () => { for (const c of [...world.values()]) exitWorld(c); flush(); process.exit(0); };
process.on('SIGINT', bye); process.on('SIGTERM', bye);
server.listen(PORT, () => console.log('Carr Tunner online em http://localhost:' + PORT));
