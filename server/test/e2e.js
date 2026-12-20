// Prova completa della rete (spec parte 4, «Prova automatica della rete»): server locale su una porta libera,
// client Godot headless (tools/net_client.gd) che giocano partite intere passando dal server; alla fine le copie
// devono essere identiche (stesso digest, stesso numero di comandi nel registro).
// Uso: npm run e2e [-- nome-caso]   (GODOT=percorso dell'eseguibile, facoltativo)
'use strict';
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const net = require('net');
const WebSocket = require('ws');

const ROOT = path.resolve(__dirname, '..', '..');
const SERVER = path.join(ROOT, 'server', 'server.js');
const GODOT = process.env.GODOT || 'Z:\\Claude\\tools\\godot\\Godot_v4.7.2-stable_win64_console.exe';
const CASE_LIMIT_MS = 180000;

// Online: gioco base, Navigatori e Metropoli e Sentinelle; il server riporta le altre a 0 (READY = [0, 1, 2]).
const CASES = [
  { name: 'base-4', options: '0,0,0', clients: 2, seats: 4, expansion: 0, trade: true },
  { name: 'meta8-eventi', options: '8,1,0', clients: 2, seats: 4, expansion: 0, goal: 8, events: true, trade: true },
  // Un client vecchio chiede un'espansione: il server la riporta al gioco base.
  { name: 'navigatori-4', options: '0,0,1', clients: 2, seats: 4, expansion: 1, trade: true },
  { name: 'metropoli-4', options: '0,0,2', clients: 2, seats: 4, expansion: 2, trade: true },
  { name: 'corsari-4', options: '0,0,3', clients: 2, seats: 4, expansion: 3, trade: true },
  { name: 'espansione-forzata', options: '0,0,4', clients: 2, seats: 4, expansion: 0, goal: 10 },
  // 5 posti: 3 client Godot + 2 persone (client ws grezzi) che escono con `leave` appena parte la partita → i loro
  // posti diventano bot per sempre, guidati dalla guida.
  { name: 'cinque-posti', options: '0,0,0', clients: 3, dummies: 2, seats: 5, expansion: 0 },
  // 2 persone, la guida sceglie 6 posti: 4 bot guidati dalla guida.
  { name: 'sei-posti-scelti', options: '0,0,0', clients: 2, seats: 6, expansion: 0, table: 6 },
  // La guida (posto 0) esce al turno 15: il suo posto passa a un bot, guida il posto umano più basso rimasto.
  { name: 'uscita-a-meta', options: '0,0,0', clients: 3, seats: 4, expansion: 0, quitTurn: 15 },
  // Rivincita: finita la prima partita la guida manda `lobby` e poi `start`; si confrontano i digest di entrambe.
  { name: 'rivincita', options: '0,0,0', clients: 2, seats: 4, expansion: 0, games: 2, trade: true },
  // A Bruno cade il collegamento al turno 12 con un suo comando in volo; il bot della guida gioca il suo posto,
  // dopo 3 s OnlineHub rientra (`rejoin` con from = comandi in mano) e finisce online, uguale agli altri.
  { name: 'rientro', options: '0,0,0', clients: 3, seats: 4, expansion: 0, dropTurn: 12, backAfter: 3 },
  // Come sopra, ma l'app «si chiude»: un OnlineHub nuovo legge la stanza dal disco e rientra con from = 0.
  { name: 'riapertura', options: '0,0,0', clients: 3, seats: 4, expansion: 0, dropTurn: 12, backAfter: 3, reopen: true },
  // La guida smette di mandare messaggi (niente battito) al turno 10: dopo AWAY_MS passa al posto umano presente
  // più basso, i bot continuano, la partita finisce uguale per tutti.
  { name: 'guida-assente', options: '0,0,0', clients: 3, seats: 4, expansion: 0, muteTurn: 10, env: { AWAY_MS: '6000', SWEEP_MS: '250' } },
  // 35 righe di chat in sala: chi entra dopo ne riceve 30 nella storia.
  // Spettatore: Anna e Bruno partono in Metropoli e Sentinelle, Carla entra 6 s dopo a partita cominciata: guarda
  // (posto -1), riceve tutto il registro, chatta e vede la stessa partita fino alla fine.
  { name: 'spettatore', options: '0,0,2', clients: 3, members: 2, seats: 4, expansion: 2, joinAfter: { 2: 6 }, watchers: [2] },
  { name: 'chat-storia', options: '0,0,0', clients: 2, seats: 4, expansion: 0, chats: 35, history: 30 },
];

function freePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once('error', reject);
    s.listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); });
  });
}

function startServer(port, extraEnv) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [SERVER], { env: { ...process.env, ...(extraEnv || {}), PORT: String(port) }, stdio: ['ignore', 'pipe', 'pipe'] });
    const timer = setTimeout(() => reject(new Error('il server non parte')), 10000);
    child.stdout.on('data', (d) => { if (String(d).includes('in ascolto')) { clearTimeout(timer); resolve(child); } });
    child.on('exit', (code) => { clearTimeout(timer); reject(new Error('server uscito con ' + code)); });
  });
}

function runClient(args) {
  return new Promise((resolve) => {
    const child = spawn(GODOT, ['--headless', '--path', ROOT, '--script', 'res://tools/net_client.gd', '--', ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => { out += d; });
    child.stderr.on('data', (d) => { err += d; });
    child.on('exit', (code) => {
      const line = out.split(/\r?\n/).find((l) => l.startsWith('RESULT '));
      let result = null;
      try { result = line ? JSON.parse(line.slice(7)) : null; } catch (e) { result = null; }
      resolve({ code, result, out, err, child });
    });
    runClient.children.push(child);
  });
}
runClient.children = [];

// Una persona che entra e se ne va appena comincia la partita (il suo posto diventa un bot).
function dummy(url, codeFile, name) {
  return new Promise((resolve, reject) => {
    const wait = setInterval(() => {
      if (!fs.existsSync(codeFile)) return;
      clearInterval(wait);
      const code = fs.readFileSync(codeFile, 'utf8').trim();
      const ws = new WebSocket(url);
      ws.on('open', () => ws.send(JSON.stringify({ t: 'join', v: 2, code, name })));
      ws.on('message', (data) => {
        const msg = JSON.parse(String(data));
        if (msg.t === 'start') { ws.send(JSON.stringify({ t: 'leave' })); ws.close(); resolve(msg); }
        if (msg.t === 'error') reject(new Error(msg.text));
      });
      ws.on('error', reject);
    }, 50);
  });
}

async function runCase(c) {
  const port = await freePort();
  const server = await startServer(port, c.env);
  const url = `ws://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'bkb-e2e-'));
  const codeFile = path.join(dir, 'code.txt');
  const members = c.members || c.clients + (c.dummies || 0);
  const timeout = String(Math.floor(CASE_LIMIT_MS / 1000) - 10);
  const started = Date.now();
  const names = ['Anna', 'Bruno', 'Carla'];
  const jobs = [];
  for (let i = 0; i < c.clients; i++) {
    const args = [`url=${url}`, `role=${i === 0 ? 'create' : 'join'}`, `name=${names[i]}`, `code_file=${codeFile}`, `timeout=${timeout}`];
    if (i === 0) args.push(`options=${c.options}`, `members=${members}`);
    if (i === 0 && c.table) args.push(`table=${c.table}`);
    if (c.trade) args.push('trade=1');
    if (c.quitTurn && i === 0) args.push(`quit_turn=${c.quitTurn}`);
    if (c.games) args.push(`games=${c.games}`);
    if (c.dropTurn && i === 1) args.push(`drop=${c.dropTurn}`, `back_after=${c.backAfter || 3}`);
    if (c.reopen && i === 1) args.push('reopen=1');
    if (c.muteTurn && i === 0) args.push(`mute=${c.muteTurn}`);
    if (c.chats && i === 0) args.push(`chats=${c.chats}`);
    if (c.joinAfter && c.joinAfter[i]) args.push(`join_after=${c.joinAfter[i]}`);
    jobs.push(runClient(args));
  }
  const dummies = [];
  for (let d = 0; d < (c.dummies || 0); d++) dummies.push(dummy(url, codeFile, 'Ospite' + d));
  const killer = setTimeout(() => runClient.children.forEach((ch) => { try { ch.kill(); } catch (e) { /* */ } }), CASE_LIMIT_MS);
  const results = await Promise.all(jobs);
  clearTimeout(killer);
  await Promise.allSettled(dummies);
  server.kill();
  fs.rmSync(dir, { recursive: true, force: true });
  return { results, seconds: (Date.now() - started) / 1000 };
}

function check(c, { results }) {
  const problems = [];
  const res = results.map((r) => r.result);
  results.forEach((r, i) => {
    if (!r.result) problems.push(`client ${i}: nessun RESULT (uscita ${r.code})\n${r.err.slice(-1500)}`);
    else if (r.code !== 0) problems.push(`client ${i}: uscita ${r.code}, stato ${r.result.status}\n${r.err.slice(-1500)}`);
    if (/SCRIPT ERROR|ERROR:/.test(r.out + r.err)) problems.push(`client ${i}: errori nel log\n${(r.out + r.err).match(/.*(SCRIPT ERROR|ERROR:).*/)[0]}`);
  });
  if (problems.length) return problems;
  if (c.dropTurn) {
    const dropped = res.filter((r) => r.dropped);
    if (dropped.length !== 1) problems.push(`client caduti ${dropped.length}, atteso 1`);
    for (const r of dropped) {
      if (r.resumes < 1) problems.push(`${r.name}: nessun resume dopo la caduta`);
      if (c.reopen && r.rebuilt < 1) problems.push(`${r.name}: riapertura senza ricostruzione da 0`);
      if (!c.reopen && r.rebuilt !== 0) problems.push(`${r.name}: rientro ricostruito da capo invece dei soli comandi mancanti`);
    }
  }
  if (c.muteTurn) {
    const m = res.filter((r) => r.muted);
    if (m.length !== 1 || m[0].status !== 'muted') problems.push(`la guida muta non è stata dichiarata assente (${m.map((r) => r.status)})`);
  }
  const finishers = res.filter((r) => r.status !== 'left' && !r.muted);
  if (c.quitTurn && res[0].status !== 'left') problems.push('la guida doveva uscire a metà partita');
  for (const r of finishers) {
    if (r.status !== 'over' || r.phase !== 8) problems.push(`${r.name}: partita non finita (${r.status})`);
    if (r.seats !== c.seats) problems.push(`${r.name}: posti ${r.seats}, attesi ${c.seats}`);
    if (r.expansion !== c.expansion) problems.push(`${r.name}: espansione ${r.expansion}, attesa ${c.expansion}`);
    if (c.goal && r.goal !== c.goal) problems.push(`${r.name}: meta ${r.goal}, attesa ${c.goal}`);
    if (c.events && r.events !== true) problems.push(`${r.name}: eventi spenti`);
    if (r.offline) problems.push(`${r.name}: è passato offline`);
    // chi entra tardi (spettatore) non riceve dal vivo le chat scritte prima del suo ingresso
    const late = (c.watchers || []).includes(res.indexOf(r));
    if (r.chats_in < (late ? 1 : c.clients - (c.quitTurn || c.muteTurn ? 1 : 0))) problems.push(`${r.name}: chat ricevute ${r.chats_in}`);
    if (r.gaps !== 0) problems.push(`${r.name}: buchi nel registro ${r.gaps}`);
    // [M9] ogni client ha un account e la guida riferisce la fine: vinte + perse = partite giocate a un posto
    if (!/^[A-Z]{6}$/.test(r.acc_code || '')) problems.push(`${r.name}: nessun account (${r.acc_code})`);
    else if (r.seat >= 0 && !c.dropTurn && !c.quitTurn && !c.muteTurn && r.acc_wins + r.acc_losses !== (c.games || 1)) problems.push(`${r.name}: storico ${r.acc_wins}/${r.acc_losses}, attese ${c.games || 1} partite`);
    else if (r.seat >= 0 && r.acc_wins !== (r.winner === r.seat && (c.games || 1) === 1 ? 1 : r.acc_wins)) problems.push(`${r.name}: vittoria non contata`);
    if (r.log_count !== res.filter((x) => x.status !== 'left' && !x.muted)[0].log_count) problems.push(`${r.name}: registro del server ${r.log_count} diverso`);
    if (r.timeouts !== 0) problems.push(`${r.name}: comandi persi ${r.timeouts}`);
    if (r.rejected !== 0) problems.push(`${r.name}: comandi rifiutati ${r.rejected}`);
    if (!r.replay_ok) problems.push(`${r.name}: il registro non rifà la stessa partita`);
    if (r.games !== (c.games || 1) || r.digests.length !== (c.games || 1)) problems.push(`${r.name}: partite ${r.games} (digest ${r.digests.length}), attese ${c.games || 1}`);
  }
  const digests = new Set(finishers.map((r) => r.digest));
  const records = new Set(finishers.map((r) => r.record));
  if (digests.size !== 1) problems.push('digest diversi: ' + [...digests].join(' '));
  if (records.size !== 1) problems.push('registri diversi: ' + [...records].join(' '));
  for (let k = 0; k < (c.games || 1); k++) {
    if (new Set(finishers.map((r) => r.digests[k])).size !== 1) problems.push(`partita ${k + 1}: digest diversi`);
  }
  if (c.games > 1 && new Set(finishers[0].digests).size !== c.games) problems.push('la rivincita ha lo stesso digest della prima partita');
  if (c.trade && !finishers.some((r) => r.h2h_answers > 0)) problems.push('nessuno scambio tra persone');
  if (c.dummies) {
    for (const r of finishers) {
      const early = r.seats_left.filter(([, turn]) => turn === 0).length;
      if (early !== c.dummies) problems.push(`${r.name}: posti lasciati all'inizio ${early}, attesi ${c.dummies}`);
    }
  }
  for (const w of c.watchers || []) {
    if (res[w].seat !== -1) problems.push(`${res[w].name}: posto ${res[w].seat}, atteso -1 (spettatore)`);
    if (res[w].resumes < 1) problems.push(`${res[w].name}: entrato senza resume`);
  }
  if (c.history) {
    const joiner = res[1];
    if (joiner.history !== c.history) problems.push(`${joiner.name}: storia della chat ${joiner.history} righe, attese ${c.history}`);
  }
  if (c.muteTurn) {
    const lowest = finishers.reduce((a, b) => (a.seat < b.seat ? a : b));
    if (!lowest.host_now || finishers.some((r) => r !== lowest && r.host_now)) problems.push('la guida non è passata al posto umano presente più basso');
    if (!finishers.every((r) => r.bots[0] === true)) problems.push('il posto 0 non è giocato dal bot');
  }
  if (c.quitTurn) {
    const lowest = finishers.reduce((a, b) => (a.seat < b.seat ? a : b));
    if (!lowest.host_now || finishers.some((r) => r !== lowest && r.host_now)) problems.push('la guida non è passata al posto umano più basso');
    if (!finishers.every((r) => r.bots[0] === true)) problems.push('il posto 0 non è diventato un bot');
  }
  return problems;
}

async function main() {
  if (!fs.existsSync(GODOT)) {
    console.error('Godot non trovato: ' + GODOT + ' (imposta GODOT=...)');
    process.exit(2);
  }
  const only = process.argv[2];
  let failed = 0;
  const rows = [];
  for (const c of CASES.filter((x) => !only || x.name.includes(only))) {
    const run = await runCase(c);
    const problems = check(c, run);
    const fin = run.results.map((r) => r.result).filter((r) => r && r.status !== 'left' && !r.muted);
    const f = fin[0] || {};
    const humans = c.clients - (c.watchers || []).length;
    const row = `${problems.length ? 'FAIL' : 'ok  '} ${c.name.padEnd(24)} posti ${f.seats} (client ${humans}, bot ${f.seats - humans}) esp ${f.expansion} meta ${f.goal}` +
      ` turni ${f.turns} registro ${f.record} vince ${f.winner} digest ${(f.digest || '').slice(0, 12)}` +
      ` uguali ${new Set(fin.map((r) => r.digest)).size === 1 ? 'sì' : 'NO'} (${fin.length} copie)` +
      ` scambi tra persone ${fin.map((r) => r.h2h_answers).join('/')} rifiutati ${fin.map((r) => r.rejected).join('/')}` +
      ` persi ${fin.map((r) => r.timeouts).join('/')}` +
      (c.games > 1 ? ` partite ${f.games}` : '') +
      (c.dropTurn ? ` rientro: ${fin.filter((r) => r.dropped).map((r) => `${r.name} posto ${r.seat}, resume ${r.resumes} (da capo ${r.rebuilt})`).join(', ')}` : '') +
      (c.muteTurn ? ` guida muta: guida ora posto ${(fin.find((r) => r.host_now) || {}).seat}` : '') +
      (c.history ? ` storia chat ${run.results[1].result && run.results[1].result.history}` : '') +
      (c.quitTurn ? ` uscita: posto ${fin[0].seats_left.map(([s, t]) => s + ' al turno ' + t).join(', ')}, guida ora posto ${fin.find((r) => r.host_now).seat}` : '') +
      ` ${run.seconds.toFixed(1)} s`;
    console.log(row);
    rows.push(row);
    if (problems.length) {
      failed++;
      problems.forEach((p) => console.log('   - ' + p));
    }
  }
  console.log(`---\nE2E: ${rows.length - failed}/${rows.length} casi passati`);
  process.exit(failed ? 1 : 0);
}

main().catch((e) => { console.error(e); process.exit(1); });
