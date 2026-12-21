// Prove del server delle stanze, protocollo v2 (docs/ui/M4_PLAN.md sezioni 2 e 4): node --test test/server.test.js
// Il server gira come processo figlio su una porta libera; i client sono WebSocket veri. Server diversi per tempi
// diversi: «main» con tempi veri, «fast» con assenza/riserva brevissime, «rate» col limite vero della chat,
// «limits» con pochi posti per stanze e registro.
// Per dire «questo messaggio è stato ignorato» si manda subito dopo una chat (sentinella): il prossimo messaggio
// ricevuto deve essere quella chat, perché il server risponde in ordine.
'use strict';
const { test, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('child_process');
const http = require('http');
const net = require('net');
const path = require('path');
const WebSocket = require('ws');

const BIG = '100000';
const CONFIGS = {
  main: { CHAT_BURST: BIG },
  fast: { CHAT_BURST: BIG, AWAY_MS: '400', RESERVE_MS: '1200', LOBBY_HOLD_MS: '800', SWEEP_MS: '50' },
  rate: {},
  limits: { CHAT_BURST: BIG, MAX_ROOMS: '2', MAX_LOG: '5', IDLE_MS: '1500', SWEEP_MS: '50' },
};
const servers = {};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function freePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once('error', reject);
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

async function server(kind = 'main') {
  if (servers[kind]) return servers[kind];
  const port = await freePort();
  const proc = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], { env: { ...process.env, DATABASE_URL: '', ...CONFIGS[kind], PORT: String(port) }, stdio: ['ignore', 'pipe', 'inherit'] });
  await new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('il server non parte')), 10000);
    proc.stdout.on('data', (d) => { if (String(d).includes('in ascolto')) { clearTimeout(t); resolve(); } });
  });
  servers[kind] = { proc, port, url: `ws://127.0.0.1:${port}` };
  return servers[kind];
}

after(() => { for (const s of Object.values(servers)) s.proc.kill(); });

class Client {
  constructor(url) {
    this.inbox = [];
    this.waiters = [];
    this.ws = new WebSocket(url);
    this.ws.on('message', (data) => {
      this.inbox.push(JSON.parse(String(data)));
      this._wake();
    });
    this.closed = new Promise((resolve) => this.ws.on('close', (code) => resolve(code)));
  }

  open() {
    return new Promise((resolve, reject) => {
      if (this.ws.readyState === 1) return resolve(this);
      this.ws.once('open', () => resolve(this));
      this.ws.once('error', reject);
    });
  }

  send(msg) { this.ws.send(JSON.stringify(msg)); }
  sendRaw(text) { this.ws.send(text); }

  _wake() {
    for (const w of [...this.waiters]) {
      const i = this.inbox.findIndex(w.pred);
      if (i >= 0) {
        const [msg] = this.inbox.splice(i, 1);
        this.waiters.splice(this.waiters.indexOf(w), 1);
        clearTimeout(w.timer);
        w.resolve(msg);
      }
    }
  }

  // il prossimo messaggio che soddisfa pred (o del tipo t); gli altri restano in coda
  next(t, pred = () => true, ms = 2000) {
    const p = (m) => (t === null || m.t === t) && pred(m);
    return new Promise((resolve, reject) => {
      const w = { pred: p, resolve, timer: setTimeout(() => reject(new Error(`nessun messaggio ${t} in ${ms} ms; in coda: ${JSON.stringify(this.inbox)}`)), ms) };
      this.waiters.push(w);
      this._wake();
    });
  }

  first(ms = 2000) { return this.next(null, () => true, ms); }

  // Dopo un messaggio che il server deve ignorare: manda una chat-sentinella e controlla che arrivi lei per prima.
  async assertIgnored(label) {
    const mark = 'sentinella ' + Math.random().toString(36).slice(2);
    this.send({ t: 'chat', text: mark });
    const msg = await this.first();
    assert.equal(msg.t, 'chat', `${label}: atteso nessun messaggio, arrivato ${JSON.stringify(msg)}`);
    assert.equal(msg.text, mark, label);
  }

  // nessun messaggio di tipo t tra quelli arrivati
  none(t) { return this.inbox.filter((m) => m.t === t); }

  drain() { this.inbox = []; }

  close() { this.ws.close(); return this.closed; }
}

async function client(kind = 'main') { return new Client((await server(kind)).url).open(); }

async function createRoom(name = 'Anna', kind = 'main') {
  const a = await client(kind);
  a.send({ t: 'create', v: 2, name });
  const room = await a.next('room');
  return { a, room, code: room.code };
}

async function joinRoom(code, name, kind = 'main') {
  const c = await client(kind);
  c.send({ t: 'join', v: 2, code, name });
  const room = await c.next('room');
  return { c, room };
}

async function rejoin(code, token, from = 0, kind = 'main') {
  const c = await client(kind);
  c.send({ t: 'rejoin', v: 2, code, token, from });
  return c;
}

// stanza con n persone, code dei messaggi svuotate
const NAMES = ['Anna', 'Bruno', 'Carla', 'Dario', 'Elsa', 'Furio', 'Gina', 'Ugo', 'Ivo', 'Lea', 'Max', 'Nadia'];
async function roomWith(n, kind = 'main', names = NAMES) {
  const { a, code, room } = await createRoom(names[0], kind);
  const members = [a];
  const tokens = [room.token];
  for (let i = 1; i < n; i++) {
    const { c, room: r } = await joinRoom(code, names[i], kind);
    tokens.push(r.token);
    for (const m of members) await m.next('room', (x) => x.players.length === i + 1);
    await c.next('chat', (x) => x.sys);
    members.push(c);
  }
  await sleep(30);
  members.forEach((m) => m.drain());
  return { members, code, tokens };
}

async function startedRoom(n, opts, kind = 'main') {
  const { members, code, tokens } = await roomWith(n, kind);
  if (opts) {
    members[0].send({ t: 'options', ...opts });
    for (const m of members) await m.next('room');
  }
  members[0].send({ t: 'start' });
  const starts = [];
  for (const m of members) starts.push(await m.next('start'));
  return { members, code, starts, tokens };
}

// la guida manda k comandi per il proprio posto; tutti li ricevono
async function play(host, others, k, seat = 0) {
  const got = [];
  for (let i = 0; i < k; i++) {
    host.send({ t: 'cmd', cmd: { p: seat, verb: 'roll', i } });
    got.push(await host.next('cmd'));
    for (const o of others) await o.next('cmd');
  }
  return got;
}

function closeAll(list) { return Promise.all(list.map((c) => (c.ws.readyState === 1 ? c.close() : null))); }

function httpGet(p, method = 'GET', kind = 'main') {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port: servers[kind].port, path: p, method }, (res) => {
      let body = '';
      res.on('data', (d) => { body += d; });
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body }));
    });
    req.on('error', reject);
    req.end();
  });
}

// ---------------------------------------------------------------------------------------------------------------

test('HTTP: / e /health rispondono ok con CORS, OPTIONS 204, altro 404', async () => {
  await server();
  for (const p of ['/', '/health', '/?sveglia=1']) {
    const h = await httpGet(p);
    assert.equal(h.status, 200, p);
    assert.match(h.headers['content-type'], /text\/plain/);
    assert.equal(h.headers['access-control-allow-origin'], '*');
    assert.match(h.body, /^ok\nStanze aperte: \d+\nProtocollo: 2\nEspansioni: [0-9,]+\n$/);
  }
  const o = await httpGet('/', 'OPTIONS');
  assert.equal(o.status, 204);
  assert.equal(o.headers['access-control-allow-origin'], '*');
  assert.equal((await httpGet('/altro')).status, 404);
});

test('versione: create/join/rejoin senza v:2 → error old', async () => {
  const x = await client();
  for (const msg of [{ t: 'create', name: 'X' }, { t: 'create', v: 1, name: 'X' }, { t: 'join', code: 'ABCD', name: 'X' }, { t: 'rejoin', v: '2', code: 'ABCD', token: 'x' }]) {
    x.send(msg);
    const e = await x.next('error');
    assert.equal(e.code, 'old', JSON.stringify(msg));
    assert.equal(e.text, 'Aggiorna il gioco: chiudi e riapri l\'app.');
  }
  await x.close();
});

test('create: codice senza I e O, guida, colore 0, opzioni, gettone, proto, membri e posti in anteprima', async () => {
  const { a, room } = await createRoom('Anna');
  assert.match(room.code, /^[ABCDEFGHJKLMNPQRSTUVWXYZ]{4}$/);
  assert.equal(room.proto, 2);
  assert.match(room.token, /^[0-9a-f]{32}$/, '16 byte casuali');
  assert.deepEqual(room.players, ['Anna']);
  assert.deepEqual(room.colors, [0]);
  assert.equal(room.you, 0);
  assert.equal(room.host, true);
  assert.equal(room.playing, false);
  assert.deepEqual(room.options, { points: 0, events: false, expansion: 0, system: false });
  assert.deepEqual(room.members, [{ name: 'Anna', color: 0, emblem: -1, present: true, seat: -1, watch: false }]);
  assert.deepEqual(room.seats, [
    { name: 'Anna', color: 0, bot: false, present: true },
    { name: 'Vael', color: 1, bot: true, present: false },
    { name: 'Orin', color: 2, bot: true, present: false },
    { name: 'Sita', color: 3, bot: true, present: false },
  ]);
  await a.close();
});

test('create: codici unici tra le stanze aperte', async () => {
  const list = [];
  const codes = new Set();
  for (let i = 0; i < 40; i++) {
    const { a, code } = await createRoom('P' + i);
    codes.add(code);
    list.push(a);
  }
  assert.equal(codes.size, 40);
  const h = await httpGet('/');
  assert.ok(Number(h.body.match(/Stanze aperte: (\d+)/)[1]) >= 40, 'il conteggio HTTP vede le stanze');
  list.forEach((a) => a.send({ t: 'leave' }));
  await closeAll(list);
});

test('nomi: caratteri non ammessi tolti, massimo 12, vuoto → «Giocatore»; doppioni «Nome 2»', async () => {
  const cases = [['  <b>Ann@!a</b> é ', 'bAnnab é'], ['Lunghissimo_nome-da tagliare', 'Lunghissimo_'], ['!!!', 'Giocatore'], [null, 'Giocatore'], ['Zoë 42', 'Zoë 42']];
  for (const [input, expected] of cases) {
    const { a, room } = await createRoom(input);
    assert.deepEqual(room.players, [expected], `nome ${JSON.stringify(input)}`);
    a.send({ t: 'leave' });
    await a.close();
  }
  const { a, code } = await createRoom('Luca');
  const { c: b, room: rb } = await joinRoom(code, 'Luca');
  assert.deepEqual(rb.players, ['Luca', 'Luca 2']);
  assert.equal(rb.you, 1);
  assert.equal(rb.host, false);
  const { c: d } = await joinRoom(code, 'Giovannissimo');
  const { c: e, room: re } = await joinRoom(code, 'Giovannissimo');
  assert.equal(re.players[3], 'Giovanniss 2', 'nome lungo: 10 caratteri + « 2»');
  await closeAll([a, b, d, e]);
});

test('gettone: solo al diretto interessato, diverso per ognuno', async () => {
  const { members: [a, b, c], code } = await roomWith(3);
  a.send({ t: 'color', color: 4 });
  const rooms = [await a.next('room'), await b.next('room'), await c.next('room')];
  const tokens = rooms.map((r) => r.token);
  assert.equal(new Set(tokens).size, 3);
  for (const r of rooms) {
    const text = JSON.stringify(r);
    for (const tk of tokens) if (tk !== r.token) assert.ok(!text.includes(tk), 'nessun gettone altrui nel messaggio');
  }
  // anche start e chat non portano gettoni
  a.send({ t: 'start' });
  const s = await b.next('start');
  assert.ok(!JSON.stringify(s).includes(tokens[0]));
  assert.ok(code);
  await closeAll([a, b, c]);
});

test('colori: chi crea ha 0, chi entra il primo libero, un colore preso non si può scegliere', async () => {
  const { a, code } = await createRoom('Anna');
  a.send({ t: 'color', color: 2 });
  assert.deepEqual((await a.next('room')).colors, [2]);
  const { c: b, room: rb } = await joinRoom(code, 'Bruno');
  assert.deepEqual(rb.colors, [2, 0]);
  await a.next('room');
  await sleep(30); a.drain(); b.drain();
  b.send({ t: 'color', color: 2 });
  await b.assertIgnored('colore di Anna');
  b.send({ t: 'color', color: 6 });
  await b.assertIgnored('colore 6 fuori dai limiti');
  b.send({ t: 'color', color: '5' });
  await b.assertIgnored('colore non numero');
  b.send({ t: 'color', color: 5 });
  assert.deepEqual((await b.next('room')).colors, [2, 5]);
  await closeAll([a, b]);
});

test('opzioni: solo la guida; espansioni fuori da READY=[0,1,2,3] rifiutate (gioco base)', async () => {
  const { members: [a, b] } = await roomWith(2);
  b.send({ t: 'options', points: 12, events: true, expansion: 0 });
  await b.assertIgnored('opzioni da chi non guida');
  await sleep(30); a.drain();
  const cases = [
    [{ points: 12, events: true, expansion: 1 }, { points: 12, events: true, expansion: 1, system: false }],
    [{ points: 5, events: false, expansion: 0 }, { points: 5, events: false, expansion: 0, system: false }],
    [{ points: 20, events: true, expansion: 0 }, { points: 20, events: true, expansion: 0, system: false }],
    [{ points: 4, events: true, expansion: 2 }, { points: 0, events: false, expansion: 2, system: false }],
    [{ points: 21, events: true, expansion: 3 }, { points: 0, events: false, expansion: 3, system: false }],
    [{ points: 12, events: true, expansion: 4 }, { points: 12, events: true, expansion: 0, system: false }],
    [{ points: 7.5, events: 'sì', expansion: '0' }, { points: 0, events: false, expansion: 0, system: false }],
    [{ points: 10, events: 1, expansion: -1 }, { points: 10, events: false, expansion: 0, system: false }],
  ];
  for (const [sent, expected] of cases) {
    a.send({ t: 'options', ...sent });
    assert.deepEqual((await a.next('room')).options, expected, JSON.stringify(sent));
    assert.deepEqual((await b.next('room')).options, expected, 'anche gli altri vedono le opzioni');
  }
  a.send({ t: 'start' });
  assert.equal((await b.next('start')).options.expansion, 0);
  await closeAll([a, b]);
});

test('join: errori con codice (no_room, full a 12), codice minuscolo accettato', async () => {
  const x = await client();
  x.send({ t: 'join', v: 2, code: 'QQQQ', name: 'X' });
  assert.deepEqual(await x.next('error'), { t: 'error', code: 'no_room', text: 'Stanza non trovata. Controlla il codice.' });
  const { members, code } = await roomWith(12);
  x.send({ t: 'join', v: 2, code, name: 'X' });
  assert.deepEqual(await x.next('error'), { t: 'error', code: 'full', text: 'La stanza è piena.' });
  members[11].send({ t: 'leave' });
  await members[0].next('room', (r) => r.players.length === 11);
  x.send({ t: 'join', v: 2, code: ` ${code.toLowerCase()} `, name: 'X' });
  assert.equal((await x.next('room')).players.length, 12, 'codice minuscolo con spazi');
  await closeAll([x, ...members]);
});

test('spettatori: oltre i posti della modalità si guarda; in partita si entra guardando; chat sì, comandi no', async () => {
  // Metropoli e Sentinelle con 5 persone: 4 posti, la quinta guarda
  const { members, code } = await roomWith(5);
  members[0].send({ t: 'options', expansion: 2 });
  const r4 = await members[4].next('room');
  assert.equal(r4.seats.length, 4);
  assert.equal(r4.watching, true);
  assert.deepEqual(r4.members.map((m) => m.watch), [false, false, false, false, true]);
  assert.equal((await members[0].next('room')).watching, false);
  for (const m of members.slice(1, 4)) await m.next('room');
  members[0].send({ t: 'start' });
  const starts = [];
  for (const m of members) starts.push(await m.next('start'));
  assert.deepEqual(starts.map((st) => st.seat), [0, 1, 2, 3, -1]);
  assert.equal(starts[4].names.length, 4);
  assert.equal(starts[4].options.expansion, 2, 'l\'espansione resta: la quinta persona guarda');
  await sleep(30); members.forEach((m) => m.drain());
  // lo spettatore non comanda nessun posto
  members[4].send({ t: 'cmd', cmd: { p: 0, verb: 'roll' } });
  members[4].send({ t: 'cmd', cmd: { p: 3, verb: 'roll' } });
  await members[0].assertIgnored('comandi dello spettatore');
  await play(members[0], members.slice(1), 3);
  // chi entra a partita cominciata guarda: riceve tutto il registro
  const y = await client();
  y.send({ t: 'join', v: 2, code, name: 'Yuri' });
  const res = await y.next('resume');
  assert.equal(res.seat, -1);
  assert.equal(res.cmds.length, 3);
  const ry = await y.next('room');
  assert.equal(ry.watching, true);
  assert.ok((await members[0].next('chat', (l) => l.sys)).text.includes('Yuri guarda la partita'));
  // la chat dello spettatore arriva a tutti
  y.send({ t: 'chat', text: 'forza Anna' });
  assert.equal((await members[1].next('chat', (l) => !l.sys && l.name === 'Yuri')).text, 'forza Anna');
  await closeAll([y, ...members]);
});

test('spettatori nel gioco base: 6 posti al massimo, dalla settima persona si guarda', async () => {
  const { members } = await roomWith(7);
  members[0].send({ t: 'start' });
  const starts = [];
  for (const m of members) starts.push(await m.next('start'));
  assert.deepEqual(starts.map((st) => st.seat), [0, 1, 2, 3, 4, 5, -1]);
  assert.deepEqual(starts[6].bots, [false, false, false, false, false, false]);
  await closeAll(members);
});

test('spettatori: se esce ogni giocatore, uno spettatore presente guida e muove i bot', async () => {
  const { members } = await roomWith(5);
  members[0].send({ t: 'options', expansion: 1 });
  for (const m of members) await m.next('room');
  members[0].send({ t: 'start' });
  for (const m of members) await m.next('start');
  for (let i = 0; i < 4; i++) {
    members[i].send({ t: 'leave' });
    await members[4].next('left');
  }
  const r = await members[4].next('room', (x) => x.players.length === 1);
  assert.equal(r.host, true, 'lo spettatore rimasto guida');
  members[4].send({ t: 'cmd', cmd: { p: 2, verb: 'roll' } });
  assert.equal((await members[4].next('cmd')).cmd.p, 2, 'muove il bot del posto 2');
  await members[4].close();
});

test('start: posti max(4, persone), nomi e colori dei bot, seme, posto e guida; doppio start ignorato', async () => {
  const { members: [a, b] } = await roomWith(2);
  b.send({ t: 'start' });
  await b.assertIgnored('start da chi non guida');
  a.send({ t: 'color', color: 3 });
  await a.next('room'); await b.next('room');
  await sleep(30); a.drain();
  a.send({ t: 'start' });
  const sa = await a.next('start');
  const sb = await b.next('start');
  assert.deepEqual(sa.names, ['Anna', 'Bruno', 'Vael', 'Orin']);
  assert.deepEqual(sa.bots, [false, false, true, true]);
  assert.deepEqual(sa.colors, [3, 1, 0, 2], 'i bot prendono i primi colori liberi');
  assert.equal(sa.seat, 0); assert.equal(sb.seat, 1);
  assert.equal(sa.host, true); assert.equal(sb.host, false);
  assert.ok(Number.isInteger(sa.seed) && sa.seed >= 1 && sa.seed <= 2000000000, 'seme 1..2e9');
  assert.equal(sa.seed, sb.seed);
  a.send({ t: 'start' });
  await a.assertIgnored('doppio start');
  assert.equal((await b.first()).t, 'chat', 'nessun secondo start per gli altri');
  await closeAll([a, b]);
});

test('start: con 5 e 6 persone nessun bot, posti in ordine, guida al posto 0', async () => {
  for (const n of [5, 6]) {
    const { members, starts } = await startedRoom(n, { points: 9, events: true, expansion: 0 });
    assert.equal(starts[0].names.length, n);
    assert.deepEqual(starts[0].bots, Array(n).fill(false));
    assert.deepEqual(starts[0].options, { points: 9, events: true, expansion: 0, system: false });
    assert.deepEqual(starts.map((s) => s.seat), [...Array(n).keys()]);
    assert.deepEqual(starts.map((s) => s.host), [true, ...Array(n - 1).fill(false)]);
    await closeAll(members);
  }
});

test('guida per tutti: host_index e host_name nel room, anche dopo il cambio di guida', async () => {
  const { members: [a, b, c] } = await roomWith(3);
  a.send({ t: 'color', color: 4 });
  for (const m of [a, b, c]) {
    const r = await m.next('room');
    assert.equal(r.host_index, 0, 'indice della guida in members');
    assert.equal(r.host_name, 'Anna');
  }
  a.send({ t: 'leave' });
  const rb = await b.next('room', (r) => r.players.length === 2);
  const rc = await c.next('room', (r) => r.players.length === 2);
  assert.equal(rb.host, true);
  assert.equal(rb.host_index, 0);
  assert.equal(rc.host_name, 'Bruno', 'chi non guida sa che ora guida Bruno');
  assert.equal(rc.host, false);
  await closeAll([a, b, c]);
});

test('posti scelti dalla guida: 4-6, solo in sala, mai meno delle persone; restano per la rivincita', async () => {
  const { members: [a, b] } = await roomWith(2);
  const r0 = await (async () => { a.send({ t: 'color', color: 0 }); return a.next('room'); })();
  assert.equal(r0.table, 4, 'predefinito 4');
  await b.next('room');
  b.send({ t: 'seats', count: 5 });
  await b.assertIgnored('posti da chi non guida');
  await sleep(30); a.drain();
  for (const bad of [3, 7, 5.5, '5', null]) {
    a.send({ t: 'seats', count: bad });
    await a.assertIgnored(`posti ${JSON.stringify(bad)}`);
  }
  await sleep(30); b.drain();
  a.send({ t: 'seats', count: 6 });
  const ra = await a.next('room');
  const rb = await b.next('room');
  assert.equal(ra.table, 6);
  assert.equal(rb.table, 6, 'anche gli altri vedono i posti');
  assert.equal(ra.seats.length, 6, 'anteprima con 6 posti');
  assert.deepEqual(ra.seats.map((s) => s.bot), [false, false, true, true, true, true]);
  a.send({ t: 'seats', count: 5 });
  assert.equal((await a.next('room')).seats.length, 5);
  await b.next('room');
  a.send({ t: 'start' });
  const sa = await a.next('start');
  await b.next('start');
  assert.deepEqual(sa.names, ['Anna', 'Bruno', 'Vael', 'Orin', 'Sita'], '5 posti, 3 bot');
  assert.deepEqual(sa.bots, [false, false, true, true, true]);
  assert.equal(sa.options.expansion, 0, 'solo gioco base');
  a.send({ t: 'seats', count: 4 });
  await a.assertIgnored('posti a partita in corso');
  a.send({ t: 'lobby' });
  const back = await a.next('room', (r) => !r.playing);
  assert.equal(back.table, 5, 'la scelta resta per la rivincita');
  await closeAll([a, b]);
  // più persone dei posti scelti: un posto per persona
  const { members } = await roomWith(5);
  members[0].send({ t: 'seats', count: 4 });
  const r5 = await members[0].next('room');
  assert.equal(r5.table, 4);
  assert.equal(r5.seats.length, 5, 'mai meno delle persone');
  await closeAll(members);
});

test('cmd: inoltrato con indice n; verbi d\'opzione e comandi non validi scartati; bot solo dalla guida', async () => {
  const { members: [a, b] } = await startedRoom(2);
  const good = { p: 1, verb: 'offer', with: 0, give: [1, 0, 0, 0, 0], get: [0, 1, 0, 0, 0], yes: true, name: 'x'.repeat(120) };
  b.send({ t: 'cmd', cmd: good });
  assert.deepEqual(await a.next('cmd'), { t: 'cmd', cmd: good, n: 0 }, 'arriva agli altri con n');
  assert.deepEqual(await b.next('cmd'), { t: 'cmd', cmd: good, n: 0 }, 'e al mittente');
  const bad = [
    ['posto altrui', { p: 0, verb: 'roll' }],
    ['p mancante', { verb: 'roll' }],
    ['p non intero', { p: 1.5, verb: 'roll' }],
    ['p testo', { p: '1', verb: 'roll' }],
    ['p fuori dai posti', { p: 4, verb: 'roll' }],
    ['verb mancante', { p: 1, at: 3 }],
    ['verb non testo', { p: 1, verb: 7 }],
    ['oggetto annidato', { p: 1, verb: 'x', a: { b: 1 } }],
    ['testo oltre 120', { p: 1, verb: 'x', a: 'y'.repeat(121) }],
    ['comando oltre 512 byte', { p: 1, verb: 'x', a: 'y'.repeat(120), b: 'y'.repeat(120), c: 'y'.repeat(120), d: 'y'.repeat(120) }],
    ['lista oltre 16', { p: 1, verb: 'x', a: Array(17).fill(0) }],
    ['lista di testi', { p: 1, verb: 'x', a: ['a'] }],
    ['17 chiavi', Object.fromEntries([['p', 1], ['verb', 'x'], ...Array.from({ length: 15 }, (_, i) => ['k' + i, i])])],
    ['bot dalla non guida', { p: 2, verb: 'roll' }],
    ['verbo expansion', { p: 1, verb: 'expansion', value: 2 }],
    ['verbo goal', { p: 1, verb: 'goal', value: 8 }],
    ['verbo events', { p: 1, verb: 'events', on: true }],
    ['verbo missions', { p: 1, verb: 'missions', on: true }],
  ];
  for (const [label, cmd] of bad) {
    b.send({ t: 'cmd', cmd });
    await b.assertIgnored(label);
    await a.next('chat');
  }
  a.send({ t: 'cmd', cmd: { p: 3, verb: 'end' } });
  assert.deepEqual(await b.next('cmd'), { t: 'cmd', cmd: { p: 3, verb: 'end' }, n: 1 }, 'la guida comanda i bot, n cresce');
  await closeAll([a, b]);
});

test('cmd: ignorato prima della partita e fuori da una stanza; testo non JSON ignorato', async () => {
  const { members: [a] } = await roomWith(1);
  a.send({ t: 'cmd', cmd: { p: 0, verb: 'roll' } });
  await a.assertIgnored('cmd in sala d\'attesa');
  const x = await client();
  x.send({ t: 'cmd', cmd: { p: 0, verb: 'roll' } });
  x.send({ t: 'chat', text: 'nessuna stanza' });
  x.send({ t: 'hb' });
  x.send({ t: 'create', v: 2, name: 'X' });
  assert.equal((await x.first()).t, 'room', 'fuori da una stanza cmd, chat e hb sono ignorati');
  x.sendRaw('non è json');
  x.sendRaw('42');
  x.sendRaw('[1,2]');
  await x.assertIgnored('testo non JSON');
  await closeAll([a, x]);
});

test('campi non testuali (oggetti con toString non chiamabile) non fanno cadere il server', async () => {
  const bad = { toString: 1, valueOf: 1 };
  const y = await client();
  y.send({ t: 'create', v: 2, name: bad });
  const room = await y.first();
  assert.equal(room.t, 'room', 'create con nome-oggetto: stanza creata');
  assert.equal(room.players[0], 'Giocatore', 'nome-oggetto → «Giocatore»');
  y.send({ t: 'chat', text: bad });
  await y.assertIgnored('chat con testo-oggetto');
  const z = await client();
  z.send({ t: 'join', v: 2, code: bad, name: 'Zeno' });
  assert.equal((await z.first()).code, 'no_room', 'join con codice-oggetto → no_room');
  z.send({ t: 'rejoin', v: 2, code: bad, token: bad, from: bad });
  assert.equal((await z.first()).code, 'no_room', 'rejoin con campi-oggetto → no_room');
  const res = await httpGet('/health');
  assert.equal(res.status, 200, 'server ancora vivo');
  await closeAll([y, z]);
});

test('Esci in partita: `left`, il posto passa ai bot, la guida al posto umano presente più basso', async () => {
  const { members: [a, b, c] } = await startedRoom(3);
  c.send({ t: 'leave' });
  assert.deepEqual(await a.next('left'), { t: 'left', seat: 2, host: true });
  assert.deepEqual(await b.next('left'), { t: 'left', seat: 2, host: false });
  const ra = await a.next('room');
  assert.deepEqual(ra.players, ['Anna', 'Bruno']);
  assert.equal(ra.seats[2].bot, true);
  await sleep(30); b.drain(); a.drain();
  b.send({ t: 'cmd', cmd: { p: 2, verb: 'end' } });
  await b.assertIgnored('Bruno non comanda il posto 2');
  a.send({ t: 'leave' });
  assert.deepEqual(await b.next('left'), { t: 'left', seat: 0, host: true }, 'Bruno ora guida');
  b.send({ t: 'cmd', cmd: { p: 0, verb: 'end' } });
  assert.equal((await b.next('cmd')).cmd.p, 0, 'Bruno muove il bot del posto 0');
  await closeAll([a, b, c]);
});

test('rientro in partita: chiusura → away, bot della guida, rejoin con from → resume, back, storia chat', async () => {
  const { members: [a, b, c], code, tokens, starts } = await startedRoom(3);
  await play(a, [b, c], 3);
  c.ws.terminate();
  assert.deepEqual(await a.next('away'), { t: 'away', seat: 2, host: true });
  assert.deepEqual(await b.next('away'), { t: 'away', seat: 2, host: false });
  const ra = await a.next('room', (r) => r.members[2].present === false);
  assert.equal(ra.seats[2].bot, true);
  assert.equal(ra.players.length, 3, 'il posto resta tenuto');
  // la guida gioca il posto 2, Bruno no
  await sleep(30); b.drain();
  b.send({ t: 'cmd', cmd: { p: 2, verb: 'end' } });
  await b.assertIgnored('Bruno non comanda il posto di Carla');
  a.drain();
  a.send({ t: 'cmd', cmd: { p: 2, verb: 'roll' } });
  assert.equal((await b.next('cmd')).n, 3);
  await a.next('cmd');
  await play(a, [b], 2); // n = 4, 5
  const c2 = await rejoin(code, tokens[2], 2);
  const resume = await c2.next('resume');
  assert.equal(resume.seed, starts[2].seed);
  assert.deepEqual(resume.names, starts[2].names);
  assert.deepEqual(resume.colors, starts[2].colors);
  assert.equal(resume.seat, 2);
  assert.equal(resume.host, false);
  assert.deepEqual(resume.bots, [false, false, false, true], 'Carla di nuovo persona');
  assert.equal(resume.from, 2);
  assert.deepEqual(resume.cmds.map((x) => x.i ?? x.verb), [2, 'roll', 0, 1], 'registro dal comando 2 in poi');
  const log = await c2.next('chat_log');
  assert.ok(log.lines.some((l) => l.sys && l.text === 'Carla si è allontanato'));
  assert.deepEqual(await c2.next('back'), { t: 'back', seat: 2, host: false });
  assert.deepEqual(await a.next('back'), { t: 'back', seat: 2, host: true });
  assert.equal((await a.next('chat', (m) => m.sys)).text, 'Carla è tornato');
  assert.equal((await c2.next('room')).members[2].present, true);
  // il bot della guida non comanda più il posto 2: il comando in volo viene scartato
  await sleep(30); a.drain();
  a.send({ t: 'cmd', cmd: { p: 2, verb: 'roll' } });
  await a.assertIgnored('posto 2 non più del bot');
  c2.drain();
  c2.send({ t: 'cmd', cmd: { p: 2, verb: 'roll' } });
  assert.equal((await c2.next('cmd')).n, 6, 'Carla gioca di nuovo, registro continuo');
  await closeAll([a, b, c2]);
});

test('rientro: from 0 (app riaperta) → tutto il registro; from fuori limite → 0', async () => {
  const { members: [a, b], code, tokens } = await startedRoom(2);
  await play(a, [b], 4);
  b.ws.terminate();
  await a.next('away');
  const b2 = await rejoin(code, tokens[1], 0);
  const r = await b2.next('resume');
  assert.equal(r.from, 0);
  assert.deepEqual(r.cmds.map((x) => x.i), [0, 1, 2, 3]);
  b2.ws.terminate();
  await a.next('away');
  const b3 = await rejoin(code, tokens[1], 99);
  const r3 = await b3.next('resume');
  assert.equal(r3.from, 0, 'from oltre il registro → tutto da capo');
  assert.equal(r3.cmds.length, 4);
  await closeAll([a, b3]);
});

test('rientro: gettone errato → bad_token, codice errato → no_room; rejoin in sala → room + chat_log', async () => {
  const { members: [a, b], code, tokens } = await roomWith(2);
  const x = await client();
  x.send({ t: 'rejoin', v: 2, code, token: 'f'.repeat(32), from: 0 });
  assert.deepEqual(await x.next('error'), { t: 'error', code: 'bad_token', text: 'Il tuo posto non è più disponibile.' });
  x.send({ t: 'rejoin', v: 2, code, from: 0 });
  assert.equal((await x.next('error')).code, 'bad_token', 'gettone mancante');
  x.send({ t: 'rejoin', v: 2, code: 'QQQQ', token: tokens[0], from: 0 });
  assert.equal((await x.next('error')).code, 'no_room');
  b.ws.terminate();
  const rb = await a.next('room', (r) => r.members[1].present === false);
  assert.equal(rb.players.length, 2, 'in sala il posto resta tenuto');
  const b2 = await rejoin(code, tokens[1]);
  const room = await b2.next('room');
  assert.equal(room.you, 1);
  assert.equal(room.token, tokens[1]);
  assert.equal(room.host, false);
  assert.ok(Array.isArray((await b2.next('chat_log')).lines));
  assert.equal(b2.none('resume').length, 0, 'in sala niente resume');
  await closeAll([a, b2, x]);
});

test('rientro col vecchio collegamento ancora aperto: il vecchio si chiude (4001)', async () => {
  const { members: [a, b], code, tokens } = await startedRoom(2);
  const b2 = await rejoin(code, tokens[1], 0);
  await b2.next('resume');
  assert.equal(await b.closed, 4001);
  await sleep(100);
  assert.equal(a.none('away').length, 0, 'nessun away: la persona non è mai sparita');
  b2.send({ t: 'cmd', cmd: { p: 1, verb: 'roll' } });
  assert.equal((await a.next('cmd')).cmd.p, 1);
  await closeAll([a, b2]);
});

test('guida stabile: assente → passa al posto presente più basso; chi rientra non se la riprende', async () => {
  const { members: [a, b, c], code, tokens } = await startedRoom(3);
  c.ws.terminate();
  await a.next('away');
  await sleep(30);
  assert.equal(a.none('room').every((r) => r.host), true, 'Carla esce, Anna resta guida');
  a.ws.terminate();
  assert.deepEqual(await b.next('away', (m) => m.seat === 0), { t: 'away', seat: 0, host: true }, 'Bruno ora guida');
  const a2 = await rejoin(code, tokens[0], 0);
  const r = await a2.next('resume');
  assert.equal(r.host, false, 'Anna rientra senza guida');
  assert.deepEqual(await b.next('back'), { t: 'back', seat: 0, host: true });
  assert.equal((await a2.next('room')).host, false);
  await sleep(30); a2.drain(); b.drain();
  a2.send({ t: 'cmd', cmd: { p: 2, verb: 'roll' } });
  await a2.assertIgnored('Anna non guida più il bot di Carla');
  b.drain();
  b.send({ t: 'cmd', cmd: { p: 2, verb: 'roll' } });
  assert.equal((await b.next('cmd')).cmd.p, 2, 'Bruno sì');
  // tutti assenti: la guida resta; il primo che torna la prende se la guida non c'è
  b.ws.terminate();
  await a2.next('away', (m) => m.seat === 1 && m.host === true);
  a2.ws.terminate();
  await sleep(100);
  const c2 = await rejoin(code, tokens[2], 0);
  assert.equal((await c2.next('resume')).host, true, 'Carla torna da sola e guida');
  await closeAll([c2]);
});

test('away: messaggio `away` → subito al bot; qualsiasi messaggio dopo → back', async () => {
  const { members: [a, b] } = await startedRoom(2);
  b.send({ t: 'away' });
  assert.deepEqual(await a.next('away'), { t: 'away', seat: 1, host: true });
  await a.next('room', (r) => r.members[1].present === false);
  a.send({ t: 'cmd', cmd: { p: 1, verb: 'roll' } });
  assert.deepEqual(await b.next('cmd'), { t: 'cmd', cmd: { p: 1, verb: 'roll' }, n: 0 }, 'l\'assente riceve ancora i comandi');
  b.send({ t: 'away' });
  await sleep(50);
  assert.equal(a.none('away').length, 0, 'doppio away ignorato');
  b.send({ t: 'hb' });
  assert.deepEqual(await a.next('back'), { t: 'back', seat: 1, host: true });
  assert.deepEqual(await b.next('back'), { t: 'back', seat: 1, host: false });
  await closeAll([a, b]);
});

test('away per battito mancante (AWAY_MS brevi): niente messaggi → away; hb → back; hb regolari → presente', async () => {
  const { members: [a, b] } = await startedRoom(2, null, 'fast');
  const beat = setInterval(() => a.send({ t: 'hb' }), 100);
  try {
    // Bruno tace: dopo 400 ms risulta assente, il collegamento resta aperto
    const away = await b.next('away', () => true, 2000);
    assert.deepEqual(away, { t: 'away', seat: 1, host: false });
    assert.equal(b.ws.readyState, 1);
    assert.equal((await a.next('away')).seat, 1);
    b.send({ t: 'hb' });
    assert.deepEqual(await a.next('back'), { t: 'back', seat: 1, host: true });
    // Anna batte ogni 100 ms: mai assente
    assert.ok(a.none('away').every((m) => m.seat !== 0));
  } finally { clearInterval(beat); }
  await closeAll([a, b]);
});

test('gettone scaduto (RESERVE_MS brevi): left definitivo, poi bad_token; stanza vuota cancellata', async () => {
  const { members: [a, b], code, tokens } = await startedRoom(2, null, 'fast');
  const beat = setInterval(() => a.send({ t: 'hb' }), 100);
  try {
    b.ws.terminate();
    assert.deepEqual(await a.next('away'), { t: 'away', seat: 1, host: true });
    assert.deepEqual(await a.next('left', () => true, 3000), { t: 'left', seat: 1, host: true });
    const r = await a.next('room', (x) => x.players.length === 1);
    assert.equal(r.seats[1].bot, true);
    const b2 = await rejoin(code, tokens[1], 0, 'fast');
    assert.equal((await b2.next('error')).code, 'bad_token');
    await b2.close();
  } finally { clearInterval(beat); }
  a.ws.terminate();
  await sleep(2200); // away dopo la chiusura, poi riserva di 1200 ms scaduta → nessuno → stanza cancellata
  const x = await rejoin(code, tokens[0], 0, 'fast');
  assert.equal((await x.next('error')).code, 'no_room');
  await x.close();
});

test('sala d\'attesa: posto tenuto LOBBY_HOLD_MS poi il membro esce; guida al primo presente', async () => {
  const { members: [a, b, c], code, tokens } = await roomWith(3, 'fast');
  const beat = setInterval(() => { b.send({ t: 'hb' }); c.send({ t: 'hb' }); }, 100);
  try {
    a.ws.terminate();
    const r1 = await b.next('room', (r) => r.members[0].present === false);
    assert.equal(r1.host, true, 'Bruno guida subito');
    assert.equal(r1.players.length, 3);
    const r2 = await b.next('room', (r) => r.players.length === 2, 2000);
    assert.deepEqual(r2.players, ['Bruno', 'Carla']);
    assert.equal(r2.host, true);
    const a2 = await rejoin(code, tokens[0], 0, 'fast');
    assert.equal((await a2.next('error')).code, 'bad_token');
    await a2.close();
  } finally { clearInterval(beat); }
  await closeAll([b, c]);
});

test('sala d\'attesa: Esci della guida → guida al primo rimasto; stanza vuota cancellata', async () => {
  const { members: [a, b], code } = await roomWith(2);
  a.send({ t: 'leave' });
  const rb = await b.next('room', (r) => r.players.length === 1);
  assert.equal(rb.host, true);
  assert.equal(rb.you, 0);
  a.send({ t: 'create', v: 2, name: 'Anna' });
  assert.notEqual((await a.next('room')).code, code, '`leave` lascia aperto il collegamento');
  b.send({ t: 'leave' });
  const x = await client();
  x.send({ t: 'join', v: 2, code, name: 'X' });
  assert.equal((await x.next('error')).code, 'no_room', 'stanza vuota cancellata');
  await closeAll([a, b, x]);
});

test('lobby: solo la guida riporta tutti in sala, registro azzerato, rivincita', async () => {
  const { members: [a, b] } = await startedRoom(2);
  await play(a, [b], 2);
  b.send({ t: 'lobby' });
  await b.assertIgnored('lobby da chi non guida');
  await sleep(30); a.drain();
  a.send({ t: 'lobby' });
  assert.equal((await a.next('room')).playing, false);
  assert.equal((await b.next('room')).playing, false);
  b.send({ t: 'cmd', cmd: { p: 1, verb: 'roll' } });
  await b.assertIgnored('cmd dopo lobby');
  await sleep(30); a.drain();
  a.send({ t: 'start' });
  assert.equal((await b.next('start')).seat, 1, 'rivincita');
  a.send({ t: 'cmd', cmd: { p: 0, verb: 'roll' } });
  assert.equal((await b.next('cmd')).n, 0, 'registro nuovo');
  await closeAll([a, b]);
});

test('chat: id crescente, nome e colore, sys per entrate, controllo tolti, massimo 120, vuota ignorata', async () => {
  const { a, code } = await createRoom('Anna');
  const { c: b } = await joinRoom(code, 'Bruno');
  const entered = await a.next('chat');
  assert.equal(entered.sys, true);
  assert.equal(entered.text, 'Bruno è entrato');
  assert.equal(entered.color, -1);
  const log = await b.next('chat_log');
  assert.deepEqual(log.lines, [], 'chi entra riceve la storia (qui vuota)');
  a.send({ t: 'chat', text: '  ciao\n\ta\u0007tutti  ' });
  const cb = await b.next('chat', (m) => !m.sys);
  assert.deepEqual(cb, { t: 'chat', id: entered.id + 1, name: 'Anna', color: 0, text: 'ciao  a tutti', sys: false });
  assert.deepEqual(await a.next('chat', (m) => !m.sys), cb, 'anche al mittente');
  a.send({ t: 'chat', text: 'z'.repeat(300) });
  assert.equal((await b.next('chat', (m) => !m.sys)).text.length, 120);
  await sleep(30); a.drain();
  a.send({ t: 'chat', text: '   \n ' });
  a.send({ t: 'chat' });
  await a.assertIgnored('chat vuota');
  await closeAll([a, b]);
});

test('storia chat: chi entra o rientra riceve gli ultimi 30 messaggi', async () => {
  const { a, code } = await createRoom('Anna');
  for (let i = 0; i < 35; i++) a.send({ t: 'chat', text: 'm' + i });
  for (let i = 0; i < 35; i++) await a.next('chat');
  const { c: b, room: joined } = await joinRoom(code, 'Bruno');
  const log = await b.next('chat_log');
  assert.equal(log.lines.length, 30);
  assert.deepEqual(log.lines.map((l) => l.text), Array.from({ length: 30 }, (_, i) => 'm' + (i + 5)));
  assert.ok(log.lines.every((l, i) => i === 0 || l.id === log.lines[i - 1].id + 1), 'id consecutivi');
  const token = joined.token;
  b.ws.terminate();
  await a.next('chat', (m) => m.text === 'Bruno si è allontanato');
  a.send({ t: 'chat', text: 'ultimo' });
  await a.next('chat', (m) => m.text === 'ultimo');
  const b2 = await rejoin(code, token);
  const log2 = await b2.next('chat_log');
  assert.equal(log2.lines.length, 30, 'anche al rientro');
  assert.deepEqual(log2.lines.slice(-3).map((l) => l.text), ['Bruno è entrato', 'Bruno si è allontanato', 'ultimo']);
  await closeAll([a, b2]);
});

test('limite chat (valori veri): raffica di 5, poi error rate, poi uno ogni 0,7 s', async () => {
  const { a } = await createRoom('Anna', 'rate');
  for (let i = 0; i < 7; i++) a.send({ t: 'chat', text: 'r' + i });
  const got = [];
  for (let i = 0; i < 7; i++) got.push(await a.first());
  assert.deepEqual(got.slice(0, 5).map((m) => m.text), ['r0', 'r1', 'r2', 'r3', 'r4']);
  assert.deepEqual(got.slice(5).map((m) => m.t + ':' + m.code), ['error:rate', 'error:rate']);
  await sleep(750);
  a.send({ t: 'chat', text: 'dopo' });
  assert.equal((await a.first()).text, 'dopo');
  a.send({ t: 'chat', text: 'troppo presto' });
  assert.equal((await a.first()).code, 'rate');
  await a.close();
});

test('limite: oltre 60 messaggi in un secondo un solo error rate, gli altri si perdono', async () => {
  const { members: [a] } = await roomWith(1);
  for (let i = 0; i < 70; i++) a.send({ t: 'hb' });
  assert.deepEqual(await a.next('error'), { t: 'error', code: 'rate', text: 'Troppi messaggi in un secondo: l\'ultima mossa non è arrivata.' });
  a.send({ t: 'chat', text: 'persa' });
  await sleep(300);
  assert.equal(a.inbox.length, 0, 'un solo errore e la chat oltre il limite è persa');
  await sleep(900);
  a.send({ t: 'chat', text: 'di nuovo' });
  assert.equal((await a.next('chat')).text, 'di nuovo', 'dopo un secondo si riparte');
  await a.close();
});

test('limiti: 6 persone per stanza, registro massimo, stanze massime, payload 4096', async () => {
  // registro (MAX_LOG=5 sul server «limits»)
  const { members: [a], code } = await startedRoom(1, null, 'limits');
  await play(a, [], 5);
  a.send({ t: 'cmd', cmd: { p: 0, verb: 'roll' } });
  await a.assertIgnored('registro pieno');
  // stanze (MAX_ROOMS=2): una c'è già
  const { a: b } = await createRoom('Bruno', 'limits');
  const x = await client('limits');
  x.send({ t: 'create', v: 2, name: 'X' });
  assert.equal((await x.next('error')).code, 'busy');
  b.send({ t: 'leave' });
  await sleep(50);
  x.send({ t: 'create', v: 2, name: 'X' });
  assert.equal((await x.next('room')).players[0], 'X', 'liberata una stanza si crea');
  // payload
  const y = await client('limits');
  y.send({ t: 'chat', text: 'a'.repeat(5000) });
  assert.equal(await y.closed, 1009);
  assert.ok(code);
  await closeAll([a, b, x]);
});

test('vita della stanza: dopo IDLE_MS senza comandi né chat viene cancellata, i presenti ricevono no_room', async () => {
  await sleep(1700); // le stanze delle prove precedenti scadono anche loro
  const { a, code, room } = await createRoom('Anna', 'limits');
  const beat = setInterval(() => a.send({ t: 'hb' }), 100); // il battito non tiene viva una stanza ferma
  try {
    assert.equal((await a.next('error', () => true, 4000)).code, 'no_room');
  } finally { clearInterval(beat); }
  const b = await rejoin(code, room.token, 0, 'limits');
  assert.equal((await b.next('error')).code, 'no_room');
  await closeAll([a, b]);
});

// --- account (M9): archivio in memoria (DATABASE_URL vuota) ---------------------------------------------------

async function account(name) {
  const c = await client();
  c.send({ t: 'register', name });
  const me = await c.next('me', () => true, 5000);
  return { c, me };
}

test('account: register dà gettone e codice amico di 6 lettere; hello col gettone ritrova l\'account', async () => {
  const { c, me } = await account('Anna');
  assert.match(me.code, /^[A-HJ-NP-Z]{6}$/);
  assert.equal(me.name, 'Anna');
  assert.ok(me.token.length >= 32);
  assert.equal(me.wins, 0);
  assert.ok(me.vapid.length > 40, 'chiave pubblica delle notifiche');
  await c.close();
  const d = await client();
  d.send({ t: 'hello', token: me.token });
  const again = await d.next('me');
  assert.equal(again.code, me.code);
  assert.equal(again.token, undefined, 'il gettone non torna indietro');
  d.send({ t: 'hello', token: 'x'.repeat(40) });
  assert.equal((await d.next('error')).code, 'bad_account');
  d.send({ t: 'rename', name: 'Anna<>B' });
  assert.equal((await d.next('me')).name, 'AnnaB');
  await d.close();
});

test('account: senza hello niente amici; codice sbagliato o proprio rifiutati', async () => {
  const x = await client();
  x.send({ t: 'friends' });
  assert.equal((await x.next('error')).code, 'no_account');
  await x.close();
  const { c, me } = await account('Solo');
  c.send({ t: 'friend_add', code: me.code });
  assert.equal((await c.next('error')).code, 'self_friend');
  await sleep(350);
  c.send({ t: 'friend_add', code: 'QQQQQQ' });
  assert.equal((await c.next('error')).code, 'no_friend');
  await c.close();
});

test('amici: richiesta, notizia dal vivo, accettazione, online, rimozione', async () => {
  const A = await account('Anna');
  const B = await account('Bruno');
  A.c.send({ t: 'friend_add', code: B.me.code.toLowerCase() });
  const newsB = await B.c.next('friend_news');
  assert.deepEqual([newsB.kind, newsB.name, newsB.code], ['request', 'Anna', A.me.code]);
  const fa = await A.c.next('friends', (m) => m.list.length === 1);
  assert.deepEqual(fa.list[0], { code: B.me.code, name: 'Bruno', online: false, state: 'out' });
  const fb = await B.c.next('friends', (m) => m.list.length === 1);
  assert.equal(fb.list[0].state, 'in');
  B.c.send({ t: 'friend_accept', code: A.me.code });
  assert.equal((await A.c.next('friend_news')).kind, 'accepted');
  const fa2 = await A.c.next('friends', (m) => m.list[0] && m.list[0].state === 'friend');
  assert.equal(fa2.list[0].online, true, 'Bruno collegato');
  // Bruno esce: Anna lo vede non collegato
  await B.c.close();
  const fa3 = await A.c.next('friends', (m) => m.list[0] && m.list[0].online === false);
  assert.equal(fa3.list[0].state, 'friend');
  // richiesta incrociata: se l'altro l'aveva già chiesta, friend_add la accetta
  const C = await account('Carla');
  C.c.send({ t: 'friend_add', code: A.me.code });
  await A.c.next('friend_news', (m) => m.kind === 'request');
  await sleep(350);
  A.c.send({ t: 'friend_add', code: C.me.code });
  assert.equal((await C.c.next('friend_news')).kind, 'accepted');
  A.c.send({ t: 'friend_remove', code: C.me.code });
  const fc = await C.c.next('friends', (m) => m.list.length === 0);
  assert.deepEqual(fc.list, []);
  await closeAll([A.c, C.c]);
});

test('inviti: solo da una stanza e solo agli amici; l\'amico collegato lo riceve col codice', async () => {
  const A = await account('Anna');
  const B = await account('Bruno');
  A.c.send({ t: 'friend_add', code: B.me.code });
  await B.c.next('friend_news');
  B.c.send({ t: 'friend_accept', code: A.me.code });
  await A.c.next('friend_news');
  await sleep(350);
  A.c.send({ t: 'invite', code: B.me.code });
  assert.equal((await A.c.next('error')).code, 'no_room_invite');
  A.c.send({ t: 'create', v: 2, name: 'Anna' });
  const room = await A.c.next('room');
  await sleep(350);
  A.c.send({ t: 'invite', code: B.me.code });
  const inv = await B.c.next('invite');
  assert.deepEqual([inv.name, inv.from, inv.room, inv.playing], ['Anna', A.me.code, room.code, false]);
  const ok = await A.c.next('invited');
  assert.equal(ok.online, true);
  const S = await account('Sconosciuto');
  S.c.send({ t: 'create', v: 2, name: 'S' });
  await S.c.next('room');
  S.c.send({ t: 'invite', code: B.me.code });
  assert.equal((await S.c.next('error')).code, 'not_friend');
  await closeAll([A.c, B.c, S.c]);
});

test('storico: la guida riferisce il vincitore una volta; vinte e perse a chi ha un account', async () => {
  const A = await account('Anna');
  const B = await account('Bruno');
  A.c.send({ t: 'create', v: 2, name: 'Anna' });
  const room = await A.c.next('room');
  B.c.send({ t: 'join', v: 2, code: room.code, name: 'Bruno' });
  await B.c.next('room');
  const anon = await client(); // senza account: posto 2, nessuna riga
  anon.send({ t: 'join', v: 2, code: room.code, name: 'Ugo' });
  await anon.next('room');
  await sleep(50);
  A.c.send({ t: 'start' });
  await A.c.next('start'); await B.c.next('start'); await anon.next('start');
  await sleep(30); A.c.drain(); B.c.drain();
  B.c.send({ t: 'result', winner: 1 });
  A.c.send({ t: 'result', winner: 7 });
  await A.c.assertIgnored('result di chi non guida o fuori posto');
  A.c.send({ t: 'result', winner: 1 });
  A.c.send({ t: 'result', winner: 0 });
  const meB = await B.c.next('me', (m) => m.wins === 1);
  assert.equal(meB.losses, 0);
  const meA = await A.c.next('me', (m) => m.losses === 1);
  assert.equal(meA.wins, 0, 'il secondo result è ignorato');
  await sleep(350);
  B.c.send({ t: 'history' });
  const h = await B.c.next('history');
  assert.equal(h.games.length, 1);
  assert.deepEqual([h.games[0].seat, h.games[0].won, h.games[0].winner], [1, true, 1]);
  assert.deepEqual(h.games[0].names.slice(0, 3), ['Anna', 'Bruno', 'Ugo']);
  await closeAll([A.c, B.c, anon]);
});

test('notifiche: iscrizione valida accettata, non valida rifiutata, push_off', async () => {
  const { c } = await account('Anna');
  c.send({ t: 'push_sub', sub: { endpoint: 'http://non-https', keys: { p256dh: 'a', auth: 'b' } } });
  assert.equal((await c.next('error')).code, 'bad_push');
  c.send({ t: 'push_sub', sub: { endpoint: 'https://push.example.invalid/abc', keys: { p256dh: 'BPx', auth: 'y' } } });
  await c.next('push_ok');
  c.send({ t: 'push_off' });
  assert.equal((await c.next('push_ok')).off, true);
  await c.close();
});
