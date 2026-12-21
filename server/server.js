// Server delle stanze del gioco da tavolo (protocollo v2, docs/ui/M4_PLAN.md sezione 2). Fa solo da tramite:
// tiene le stanze, decide il seme e l'ordine dei comandi, li registra e li rimanda a tutti. Le regole le applica
// ogni dispositivo, uguali per tutti. Chi cade lascia il posto a un bot e può rientrare col suo gettone.
'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const { createAccounts } = require('./accounts');

// Numeri presi dall'ambiente (le prove li accorciano); valori mancanti o non validi → predefiniti.
function env(name, fallback) {
  const value = Number(process.env[name]);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

const PORT = env('PORT', 8787);
const PROTO = 2;
// Espansioni giocabili online. Per riaprirne una basta aggiungerla qui (come SoloSetup.READY_EXPANSIONS).
const READY = [0, 1, 2, 3]; // 1 Navigatori, 2 Metropoli e Sentinelle, 3 Corsari e Pionieri: 2026-12-20
// Verbi che cambiano le regole: si scelgono in sala con `options`, mai come comando di partita.
const OPTION_VERBS = new Set(['expansion', 'goal', 'events', 'missions']);

const AWAY_MS = env('AWAY_MS', 12000); // nessun messaggio per tanto → assente (il client batte ogni 4 s)
const RESERVE_MS = env('RESERVE_MS', 4 * 60 * 60 * 1000); // posto tenuto in partita a chi è assente: tutta la partita (1.2.5)
const LOBBY_HOLD_MS = env('LOBBY_HOLD_MS', 2 * 60 * 1000); // posto tenuto in sala d'attesa
const IDLE_MS = env('IDLE_MS', 4 * 60 * 60 * 1000); // stanza senza comandi né chat → cancellata
const SWEEP_MS = env('SWEEP_MS', 1000); // ogni quanto si controllano assenze e scadenze
const PING_MS = env('PING_MS', 30000); // ping di protocollo per i collegamenti morti
const CHAT_BURST = env('CHAT_BURST', 5); // raffica di chat ammessa
const CHAT_GAP_MS = env('CHAT_GAP_MS', 700); // poi un messaggio ogni tanto
const MAX_ROOMS = env('MAX_ROOMS', 500);
const MAX_LOG = env('MAX_LOG', 8000);
const MAX_PER_SECOND = 60;
const MAX_CMD_BYTES = 512;
const CHAT_HISTORY = 30;

// Posti a tavola: almeno 4 (i vuoti li gioca un bot), fino a 6 persone (solo gioco base).
const SEATS = 4;
const MAX_SEATS = 6;
const MAX_MEMBERS = 12; // chi non trova posto guarda (spettatore) e usa la chat
const COLORS = 6;
const EMBLEMS = 14; // Palette.EMBLEM_COUNT nel client
const BOT_NAMES = ['Vael', 'Orin', 'Sita', 'Nemi', 'Kaan', 'Mira'];
const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';

const ERRORS = {
  old: 'Aggiorna il gioco: chiudi e riapri l\'app.',
  no_room: 'Stanza non trovata. Controlla il codice.',
  playing: 'La partita è già cominciata.',
  full: 'La stanza è piena.',
  bad_token: 'Il tuo posto non è più disponibile.',
  rate: 'Troppi messaggi in un secondo: l\'ultima mossa non è arrivata.',
  chat_rate: 'Piano con la chat: aspetta un attimo.',
  busy: 'Il server è pieno: riprova tra poco.',
};

const rooms = new Map();

// Account, amici, inviti, storico e notifiche (accounts.js): funzionano anche fuori da una stanza.
const accounts = createAccounts({
  send: (conn, msg) => sendWs(conn.ws, msg),
  cleanName: (name) => cleanName(name),
  roomOf: (conn) => (conn.member && conn.member.room ? { code: conn.member.room.code, playing: conn.member.room.playing } : null),
});

// --- invio ---------------------------------------------------------------------------------------------------

function sendWs(ws, message) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(message));
}

function sendTo(member, message) {
  if (member && member.conn) sendWs(member.conn.ws, message);
}

function error(code, text) {
  return { t: 'error', code, text: text || ERRORS[code] };
}

// A tutti i membri col collegamento aperto, anche gli assenti: così il loro registro resta senza buchi.
function broadcast(room, make) {
  room.members.forEach((member) => sendTo(member, typeof make === 'function' ? make(member) : make));
}

// --- stanza --------------------------------------------------------------------------------------------------

function newCode() {
  for (;;) {
    let code = '';
    for (let i = 0; i < 4; i++) code += LETTERS[crypto.randomInt(LETTERS.length)];
    if (!rooms.has(code)) return code;
  }
}

// Solo testi e numeri dal client: String() su un oggetto come {"toString":1} lancia un errore e farebbe cadere il server.
function asText(value) {
  return typeof value === 'string' ? value : (typeof value === 'number' && Number.isFinite(value) ? String(value) : '');
}

function cleanName(name) {
  const text = asText(name).replace(/[^\p{L}\p{N} _-]/gu, '').trim().slice(0, 12);
  return text || 'Giocatore';
}

// Due persone con lo stesso nome nella stessa stanza: la seconda diventa «Nome 2».
function uniqueName(room, name) {
  const taken = room.members.map((m) => m.name);
  if (!taken.includes(name)) return name;
  for (let n = 2; ; n++) {
    const other = name.slice(0, 10) + ' ' + n;
    if (!taken.includes(other)) return other;
  }
}

// Un comando della partita porta solo numeri, testi brevi, sì/no e liste di numeri: niente oggetti annidati.
function cleanCmd(cmd) {
  if (typeof cmd !== 'object' || cmd === null || Array.isArray(cmd)) return null;
  const out = {};
  const keys = Object.keys(cmd);
  if (keys.length > 16) return null;
  for (const key of keys) {
    const value = cmd[key];
    const plain = (v) => typeof v === 'number' ? Number.isFinite(v) : (typeof v === 'boolean' || (typeof v === 'string' && v.length <= 120));
    if (plain(value)) out[key] = value;
    else if (Array.isArray(value) && value.length <= 16 && value.every((v) => typeof v === 'number' && Number.isFinite(v))) out[key] = value;
    else return null;
  }
  // Un comando vero sta sotto i 200 byte: il tetto tiene piccolo il registro (8000 comandi per stanza in memoria).
  if (JSON.stringify(out).length > MAX_CMD_BYTES) return null;
  return typeof out.verb === 'string' && !OPTION_VERBS.has(out.verb) ? out : null;
}

function freeColor(taken) {
  for (let c = 0; c < COLORS; c++) if (!taken.includes(c)) return c;
  return 0;
}

// Posti della prossima partita: le persone nell'ordine d'entrata, poi i bot con nomi e primi colori liberi.
// Quanti posti: gioco base = quelli scelti dalla guida (4-6, `seats`), mai meno delle persone (fino a 6);
// espansioni = sempre 4. Chi resta fuori (dalla quinta persona in un'espansione, dalla settima nel base) guarda.
function seatCount(room) {
  if ((room.options && room.options.expansion) > 0) return SEATS;
  return Math.min(MAX_SEATS, Math.max(room.table || SEATS, room.members.length));
}

function layout(room) {
  const count = seatCount(room);
  const colors = room.members.slice(0, count).map((m) => m.color);
  const seats = [];
  for (let seat = 0; seat < count; seat++) {
    const member = room.members[seat] || null;
    let color;
    if (member) color = member.color;
    else { color = freeColor(colors); colors.push(color); }
    seats.push({ member, name: member ? member.name : BOT_NAMES[seat - room.members.length] || 'Bot', color,
      emblem: member && Number.isInteger(member.emblem) ? member.emblem : -1 });
  }
  return seats;
}

function ownsSeat(room, member) {
  return room.playing && member.seat >= 0 && room.seats[member.seat] === member;
}

// Un posto lo gioca il bot quando non ha una persona presente.
function bots(room) {
  return room.seats.map((member) => !(member && member.present));
}

function seatsView(room) {
  if (room.playing) {
    return room.seats.map((member, seat) => ({ name: room.game.names[seat], color: room.game.colors[seat],
      bot: !(member && member.present), present: !!(member && member.present) }));
  }
  return layout(room).map((s) => ({ name: s.name, color: s.color, bot: !s.member, present: !!(s.member && s.member.present) }));
}

// Guida stabile: cambia solo se esce o risulta assente; allora va al posto umano presente più basso (in sala al
// primo membro presente). Se nessuno è presente resta com'è finché qualcuno torna.
function ensureHost(room) {
  const current = room.host;
  const inRoom = !!current && room.members.includes(current);
  let next = null;
  if (room.playing) {
    if (inRoom && current.present && ownsSeat(room, current)) return false;
    const player = room.seats.find((m) => m && m.present);
    if (player) next = player;
    // nessun giocatore presente: guida (e muove i bot) uno spettatore presente, finche' torna un giocatore
    else if (inRoom && current.present) return false;
    else next = room.members.find((m) => m.present) || (inRoom && ownsSeat(room, current) ? current : room.seats.find((m) => m)) || null;
  } else {
    if (inRoom && current.present) return false;
    next = room.members.find((m) => m.present) || (inRoom ? current : room.members[0]) || null;
  }
  if (next === current) return false;
  room.host = next;
  return true;
}


// `host` = «tu sei la guida»; `host_index`/`host_name` dicono a tutti chi guida (indice in `members`, -1 = nessuno).
// `table` = posti scelti dalla guida (4-6); `seats` è l'anteprima vera (mai meno delle persone).
function roomMessage(room, member) {
  const hostIndex = room.members.indexOf(room.host);
  return { t: 'room', proto: PROTO, code: room.code, players: room.members.map((m) => m.name), colors: room.members.map((m) => m.color),
    you: room.members.indexOf(member), options: room.options, host: room.host === member, playing: room.playing, token: member.token,
    members: room.members.map((m, i) => ({ name: m.name, color: m.color, emblem: Number.isInteger(m.emblem) ? m.emblem : -1,
      present: m.present, seat: m.seat,
      watch: room.playing ? m.seat < 0 : i >= seatCount(room) })), seats: seatsView(room), watching: watching(room, member),
    table: room.table || SEATS, host_index: hostIndex, host_name: hostIndex >= 0 ? room.host.name : '' };
}

// Spettatore: in partita senza posto, in sala oltre i posti della modalità.
function watching(room, member) {
  return room.playing ? !ownsSeat(room, member) : room.members.indexOf(member) >= seatCount(room);
}

function tellRoom(room) {
  broadcast(room, (member) => roomMessage(room, member));
}

function addChat(room, member, text, sys) {
  const line = { id: ++room.chatSeq, name: sys ? '' : member.name, color: sys ? -1 : member.color, text, sys: !!sys };
  room.chat.push(line);
  if (room.chat.length > CHAT_HISTORY) room.chat.splice(0, room.chat.length - CHAT_HISTORY);
  broadcast(room, { t: 'chat', ...line });
}

function sendChatLog(room, member) {
  sendTo(member, { t: 'chat_log', lines: room.chat });
}

function touch(room) {
  room.lastActivity = Date.now();
}

function newMember(conn, room, name) {
  const member = { conn, room, name, color: freeColor(room.members.map((m) => m.color)), seat: -1, account: conn.account || 0,
    token: crypto.randomBytes(16).toString('hex'), present: true, awaySince: 0, chatTokens: CHAT_BURST, chatAt: Date.now() };
  conn.member = member;
  room.members.push(member);
  return member;
}

function deleteRoom(room, tell) {
  if (rooms.get(room.code) !== room) return;
  rooms.delete(room.code);
  for (const member of room.members) {
    if (tell) sendTo(member, error('no_room'));
    if (member.conn) member.conn.member = null;
    member.conn = null;
    member.room = null;
  }
  room.members = [];
}

// --- presenza ------------------------------------------------------------------------------------------------

function markAway(member) {
  const room = member.room;
  if (!room || !member.present) return;
  member.present = false;
  member.awaySince = Date.now();
  ensureHost(room);
  if (ownsSeat(room, member)) broadcast(room, (m) => ({ t: 'away', seat: member.seat, host: m === room.host }));
  addChat(room, member, member.name + ' si è allontanato', true);
  tellRoom(room);
}

function markBack(member) {
  const room = member.room;
  if (!room || member.present) return;
  member.present = true;
  member.awaySince = 0;
  ensureHost(room);
  if (ownsSeat(room, member)) broadcast(room, (m) => ({ t: 'back', seat: member.seat, host: m === room.host }));
  addChat(room, member, member.name + ' è tornato', true);
  tellRoom(room);
}

// Uscita definitiva: «Esci», gettone scaduto, oppure un'altra stanza dallo stesso collegamento.
function removeMember(member, tellSelf) {
  const room = member.room;
  if (!room) return;
  const seat = ownsSeat(room, member) ? member.seat : -1;
  if (seat >= 0) room.seats[seat] = null;
  room.members = room.members.filter((m) => m !== member);
  ensureHost(room);
  if (seat >= 0) {
    // Il suo posto lo gioca per sempre un bot, guidato da chi guida la stanza.
    if (tellSelf) sendTo(member, { t: 'left', seat, host: false });
    broadcast(room, (m) => ({ t: 'left', seat, host: m === room.host }));
  }
  member.room = null;
  if (member.conn) member.conn.member = null;
  member.conn = null;
  if (room.members.length === 0) return deleteRoom(room, false);
  addChat(room, member, member.name + ' è uscito', true);
  tellRoom(room);
}

// --- partita -------------------------------------------------------------------------------------------------

function startGame(room) {
  const seats = layout(room);
  const names = seats.map((s) => s.name);
  const colors = seats.map((s) => s.color);
  const emblems = seats.map((s) => s.emblem); // -1 = simbolo del posto (il client sceglie)
  // In 5 o 6 si gioca solo il gioco base (seatCount da' gia' 4 posti alle espansioni).
  const options = seats.length > SEATS ? { ...room.options, expansion: 0 } : { ...room.options };
  const seed = 1 + crypto.randomInt(2000000000);
  room.playing = true;
  room.seats = seats.map((s) => s.member);
  room.members.forEach((m) => { m.seat = room.seats.indexOf(m); });
  room.game = { seed, names, colors, emblems, options };
  room.log = [];
  ensureHost(room);
  touch(room);
  const list = bots(room);
  broadcast(room, (m) => ({ t: 'start', seed, names, colors, emblems, seat: m.seat, bots: list, host: m === room.host, options }));
}

function backToLobby(room) {
  room.playing = false;
  room.seats = [];
  room.game = null;
  room.log = [];
  room.members.forEach((m) => { m.seat = -1; });
  ensureHost(room);
  tellRoom(room);
}

function resumeMessage(room, member, from) {
  const g = room.game;
  return { t: 'resume', proto: PROTO, seed: g.seed, names: g.names, colors: g.colors, emblems: g.emblems || [], seat: member.seat, bots: bots(room),
    host: room.host === member, options: g.options, from, cmds: room.log.slice(from) };
}

// --- messaggi ------------------------------------------------------------------------------------------------

function onCreate(conn, message) {
  if (conn.member) removeMember(conn.member, false);
  if (rooms.size >= MAX_ROOMS) return sendWs(conn.ws, error('busy'));
  const room = { code: newCode(), members: [], seats: [], playing: false, options: { points: 0, events: false, expansion: 0, system: false },
    host: null, game: null, log: [], chat: [], chatSeq: 0, lastActivity: Date.now(), table: SEATS };
  rooms.set(room.code, room);
  const member = newMember(conn, room, cleanName(message.name));
  member.color = 0;
  room.host = member;
  tellRoom(room);
}

function onJoin(conn, message) {
  const target = rooms.get(asText(message.code).toUpperCase().trim());
  if (conn.member && conn.member.room === target) return; // già dentro: doppio tocco su «Entra»
  if (conn.member) removeMember(conn.member, false);
  if (!target) return sendWs(conn.ws, error('no_room'));
  if (target.members.length >= MAX_MEMBERS) return sendWs(conn.ws, error('full'));
  const member = newMember(conn, target, uniqueName(target, cleanName(message.name)));
  ensureHost(target);
  touch(target);
  // A partita cominciata si entra come spettatore: la partita dal registro, senza posto.
  if (target.playing) sendTo(member, resumeMessage(target, member, 0));
  tellRoom(target);
  sendChatLog(target, member);
  addChat(target, member, member.name + (watching(target, member) ? ' guarda la partita' : ' è entrato'), true);
}

function onRejoin(conn, message) {
  const room = rooms.get(asText(message.code).toUpperCase().trim());
  if (!room) return sendWs(conn.ws, error('no_room'));
  const token = typeof message.token === 'string' ? message.token : '';
  const member = token ? room.members.find((m) => m.token === token) : null;
  if (!member) return sendWs(conn.ws, error('bad_token'));
  if (conn.member && conn.member !== member) removeMember(conn.member, false);
  // Il vecchio collegamento ancora aperto (telefono che rientra prima che il server se ne accorga) si chiude.
  if (member.conn && member.conn !== conn) {
    const old = member.conn;
    old.member = null;
    member.conn = null;
    old.ws.close(4001, 'Sostituito da un nuovo collegamento');
  }
  member.conn = conn;
  conn.member = member;
  if (conn.account) member.account = conn.account;
  const wasAway = !member.present;
  member.present = true;
  member.awaySince = 0;
  ensureHost(room);
  touch(room);
  if (room.playing) { // anche lo spettatore riceve la partita (posto -1)
    let from = Number(message.from);
    if (!Number.isInteger(from) || from < 0 || from > room.log.length) from = 0;
    sendTo(member, resumeMessage(room, member, from));
  }
  sendChatLog(room, member);
  if (wasAway) {
    if (ownsSeat(room, member)) broadcast(room, (m) => ({ t: 'back', seat: member.seat, host: m === room.host }));
    addChat(room, member, member.name + ' è tornato', true);
  }
  tellRoom(room);
}

function onCmd(member, message) {
  const room = member.room;
  const cmd = cleanCmd(message.cmd);
  if (!room.playing || !cmd) return;
  const seat = cmd.p;
  if (!Number.isInteger(seat) || seat < 0 || seat >= room.seats.length) return;
  // Ognuno comanda il suo posto; i posti dei bot (vuoti o di un assente) li comanda solo la guida. Così un
  // comando del bot ancora in volo quando la persona torna viene scartato.
  const owner = room.seats[seat];
  const controller = owner && owner.present ? owner : room.host;
  if (controller !== member) return;
  if (room.log.length >= MAX_LOG) return;
  const n = room.log.length;
  room.log.push(cmd);
  touch(room);
  broadcast(room, { t: 'cmd', cmd, n });
}

function onChat(member, message) {
  const room = member.room;
  const text = asText(message.text).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, 120);
  if (!text) return;
  // Un messaggio ogni CHAT_GAP_MS con una raffica di CHAT_BURST (secchio di gettoni per persona).
  const now = Date.now();
  member.chatTokens = Math.min(CHAT_BURST, member.chatTokens + (now - member.chatAt) / CHAT_GAP_MS);
  member.chatAt = now;
  if (member.chatTokens < 1) return sendTo(member, error('rate', ERRORS.chat_rate));
  member.chatTokens -= 1;
  touch(room);
  addChat(room, member, text, false);
  pushChat(room, member, text);
}

// Chat fuori dal gioco: notifica a chi ha un account ed e' assente (gioco chiuso o in sottofondo: `away`) (una ogni CHAT_PUSH_GAP_MS
// a persona, per non riempire il telefono durante una conversazione).
const CHAT_PUSH_GAP_MS = 60000;
function pushChat(room, from, text) {
  const now = Date.now();
  for (const m of room.members) {
    if (m === from || !m.account || m.present) continue; // presente = la vede nel gioco (toast)
    if (now - (m.chatPushAt || 0) < CHAT_PUSH_GAP_MS) continue;
    m.chatPushAt = now;
    accounts.notify(m.account, 'Chat · stanza ' + room.code, from.name + ': ' + text, { kind: 'chat', room: room.code })
      .catch(() => {});
  }
}

// Fine partita riferita dalla guida: storico vinte/perse per chi al tavolo ha un account (una volta per partita).
function onResult(member, message) {
  const room = member.room;
  if (!room.playing || room.host !== member || room.game.recorded) return;
  const winner = message.winner;
  if (!Number.isInteger(winner) || winner < 0 || winner >= room.seats.length) return;
  room.game.recorded = true;
  const players = [];
  room.seats.forEach((m, seat) => { if (m && m.account) players.push({ account: m.account, seat, won: seat === winner }); });
  accounts.recordGame({ expansion: room.game.options.expansion || 0, names: room.game.names, winner, players })
    .catch((e) => console.error('Storico non salvato:', e.message));
}

function onMessage(conn, message) {
  const t = message.t;
  if (accounts.VERBS.has(t)) {
    accounts.handle(conn, message).then(() => {
      if (conn.member && conn.account) conn.member.account = conn.account;
    }).catch((e) => console.error('Account:', e && e.message));
    return;
  }
  if (t === 'create' || t === 'join' || t === 'rejoin') {
    if (message.v !== PROTO) return sendWs(conn.ws, error('old'));
    if (t === 'create') return onCreate(conn, message);
    if (t === 'join') return onJoin(conn, message);
    return onRejoin(conn, message);
  }
  const member = conn.member;
  if (!member || !member.room) return;
  const room = member.room;
  if (t === 'away') return markAway(member);
  if (t === 'leave') return removeMember(member, false);
  // Qualsiasi altro messaggio da un assente col collegamento ancora aperto vuol dire che è tornato.
  if (!member.present) markBack(member);
  switch (t) {
    case 'hb':
      break;
    case 'color': {
      // Un colore già preso da un altro resta suo.
      const wanted = message.color;
      if (room.playing || !Number.isInteger(wanted) || wanted < 0 || wanted >= COLORS) return;
      if (room.members.some((m) => m !== member && m.color === wanted)) return;
      member.color = wanted;
      tellRoom(room);
      break;
    }
    case 'emblem': {
      // Simbolo accanto al colore (lo stesso simbolo puo' averlo anche un altro: il colore distingue).
      const wanted = message.emblem;
      if (room.playing || !Number.isInteger(wanted) || wanted < 0 || wanted >= EMBLEMS) return;
      member.emblem = wanted;
      tellRoom(room);
      break;
    }
    case 'options': {
      // Le regole le sceglie la guida, prima di cominciare. Espansioni fuori da READY → gioco base.
      if (room.playing || room.host !== member) return;
      const points = message.points;
      const chosen = READY.includes(message.expansion) ? message.expansion : 0;
      // Con Metropoli e Sentinelle e con Corsari e Pionieri gli eventi cosmici sul 7 non ci sono.
      room.options = { points: Number.isInteger(points) && (points === 0 || (points >= 5 && points <= 20)) ? points : 0,
        events: message.events === true && chosen < 2, expansion: chosen, system: message.system === true };
      tellRoom(room);
      break;
    }
    case 'seats': {
      // Posti a tavola scelti dalla guida in sala: 4, 5 o 6 (solo gioco base). Con più persone dei posti scelti
      // la partita ne ha comunque uno per persona (layout).
      const count = message.count;
      if (room.playing || room.host !== member || !Number.isInteger(count) || count < SEATS || count > MAX_SEATS) return;
      room.table = count;
      tellRoom(room);
      break;
    }
    case 'start':
      // Un doppio tocco su «Avvia» non deve far partire due partite.
      if (!room.playing && room.host === member) startGame(room);
      break;
    case 'lobby':
      // Finita la partita, la guida riporta tutti nella sala d'attesa per la rivincita.
      if (room.playing && room.host === member) backToLobby(room);
      break;
    case 'cmd':
      onCmd(member, message);
      break;
    case 'chat':
      onChat(member, message);
      break;
    case 'result':
      onResult(member, message);
      break;
  }
}

// --- controlli periodici -------------------------------------------------------------------------------------

function sweep() {
  const now = Date.now();
  for (const room of [...rooms.values()]) {
    if (now - room.lastActivity > IDLE_MS) { deleteRoom(room, true); continue; }
    for (const member of [...room.members]) {
      if (member.room !== room) continue;
      if (member.present) {
        if (member.conn && now - member.conn.lastSeen > AWAY_MS) markAway(member);
      } else if (now - member.awaySince > (room.playing ? RESERVE_MS : LOBBY_HOLD_MS)) {
        removeMember(member, true);
      }
    }
  }
}

// --- HTTP e WebSocket ----------------------------------------------------------------------------------------

const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
  'Access-Control-Allow-Headers': '*', 'Cache-Control': 'no-store' };

// GET / e /health: risponde «ok» (Render controlla che il servizio sia vivo, il client lo sveglia dal menu).
const server = http.createServer((request, response) => {
  if (request.method === 'OPTIONS') {
    response.writeHead(204, CORS);
    return response.end();
  }
  const path = String(request.url || '/').split('?')[0];
  if ((request.method === 'GET' || request.method === 'HEAD') && (path === '/' || path === '/health')) {
    response.writeHead(200, { ...CORS, 'Content-Type': 'text/plain; charset=utf-8' });
    return response.end('ok\nStanze aperte: ' + rooms.size + '\nProtocollo: ' + PROTO + '\nEspansioni: ' + READY.join(',') + '\n');
  }
  response.writeHead(404, { ...CORS, 'Content-Type': 'text/plain; charset=utf-8' });
  response.end('non trovato\n');
});

const sockets = new WebSocketServer({ server, maxPayload: 4096 });

sockets.on('connection', (ws) => {
  const conn = { ws, member: null, count: 0, since: Date.now(), lastSeen: Date.now(), dead: false, warned: false };
  ws.on('pong', () => { conn.dead = false; });
  ws.on('message', (data) => {
    const now = Date.now();
    conn.dead = false;
    conn.lastSeen = now;
    // Un limite semplice: al massimo 60 messaggi al secondo per collegamento.
    if (now - conn.since > 1000) { conn.since = now; conn.count = 0; conn.warned = false; }
    if (++conn.count > MAX_PER_SECOND) {
      if (!conn.warned) { conn.warned = true; sendWs(ws, error('rate')); }
      return;
    }
    let message;
    try { message = JSON.parse(data.toString()); } catch (e) { return; }
    if (!message || typeof message !== 'object' || Array.isArray(message)) return;
    // Un messaggio strano non deve mai far cadere il server (e con lui tutte le stanze).
    try { onMessage(conn, message); } catch (e) { console.error('Messaggio scartato:', e && e.message); }
  });
  const closed = () => {
    accounts.detach(conn);
    const member = conn.member;
    conn.member = null;
    if (member && member.conn === conn) {
      member.conn = null;
      markAway(member);
    }
  };
  ws.on('close', closed);
  ws.on('error', closed);
  ws.conn = conn;
});

setInterval(sweep, SWEEP_MS);

// Collegamenti morti senza chiusura (telefono spento): dopo un ping senza risposta si chiudono.
setInterval(() => {
  sockets.clients.forEach((ws) => {
    const conn = ws.conn;
    if (!conn) return;
    if (conn.dead) return ws.terminate();
    conn.dead = true;
    ws.ping();
  });
}, PING_MS);

accounts.start().catch(() => {}); // al primo messaggio d'account si riprova
server.listen(PORT, () => console.log('Stanze in ascolto sulla porta ' + PORT + ' (protocollo ' + PROTO + ')'));
