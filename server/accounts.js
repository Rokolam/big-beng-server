// Account, amici, inviti, storico e notifiche (M9). Senza password: il telefono tiene un gettone segreto (solo il suo
// sha256 sta nel database) e ogni account ha un codice amico di 6 lettere da dare agli amici.
// Archivio: Postgres (Neon) se c'è DATABASE_URL, altrimenti in memoria (prove e server senza database).
// Le notifiche sono Web Push (VAPID): le chiavi si creano al primo avvio e restano nel database.
'use strict';
const crypto = require('crypto');

const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
const CODE_LEN = 6;
const HISTORY = 20;
const MAX_FRIENDS = 100;
const MAX_SUBS = 5; // dispositivi con le notifiche per account

function hash(token) {
  return crypto.createHash('sha256').update(String(token)).digest('hex');
}

function newCode() {
  let c = '';
  for (let i = 0; i < CODE_LEN; i++) c += LETTERS[crypto.randomInt(LETTERS.length)];
  return c;
}

function pair(a, b) {
  return a < b ? [a, b] : [b, a];
}

// --- archivio in memoria --------------------------------------------------------------------------------------

function memoryStore() {
  const accounts = new Map(); // id -> {id, code, name, tokenHash, wins, losses}
  const links = new Map(); // "a:b" -> {a, b, status, requester}
  const games = []; // {id, at, expansion, names, winner, players:[{account, seat, won}]}
  const subs = new Map(); // endpoint -> {account, sub}
  const settings = new Map();
  let nextId = 1;
  const pub = (a) => a && { id: a.id, code: a.code, name: a.name, wins: a.wins, losses: a.losses };
  return {
    kind: 'memory',
    async init() {},
    async getSetting(k) { return settings.has(k) ? settings.get(k) : null; },
    async setSetting(k, v) { settings.set(k, v); },
    async create(name, token) {
      let code;
      do code = newCode(); while ([...accounts.values()].some((a) => a.code === code));
      const a = { id: nextId++, code, name, tokenHash: hash(token), wins: 0, losses: 0 };
      accounts.set(a.id, a);
      return pub(a);
    },
    async byToken(token) {
      const h = hash(token);
      return pub([...accounts.values()].find((a) => a.tokenHash === h));
    },
    async byCode(code) { return pub([...accounts.values()].find((a) => a.code === code)); },
    async byId(id) { return pub(accounts.get(id)); },
    async rename(id, name) { const a = accounts.get(id); if (a) a.name = name; },
    async link(a, b) { const [x, y] = pair(a, b); return links.get(x + ':' + y) || null; },
    async setLink(a, b, status, requester) { const [x, y] = pair(a, b); links.set(x + ':' + y, { a: x, b: y, status, requester }); },
    async unlink(a, b) { const [x, y] = pair(a, b); links.delete(x + ':' + y); },
    async links(id) {
      const out = [];
      for (const l of links.values()) {
        if (l.a !== id && l.b !== id) continue;
        const other = accounts.get(l.a === id ? l.b : l.a);
        if (other) out.push({ id: other.id, code: other.code, name: other.name, status: l.status, requester: l.requester });
      }
      return out;
    },
    async record(game) {
      const g = { id: games.length + 1, at: new Date().toISOString(), ...game };
      games.push(g);
      for (const p of game.players) {
        const a = accounts.get(p.account);
        if (a) { if (p.won) a.wins++; else a.losses++; }
      }
    },
    async history(id) {
      return games.filter((g) => g.players.some((p) => p.account === id)).slice(-HISTORY).reverse()
        .map((g) => { const me = g.players.find((p) => p.account === id); return { at: g.at, expansion: g.expansion, names: g.names, winner: g.winner, seat: me.seat, won: me.won }; });
    },
    async addSub(id, endpoint, sub) {
      subs.set(endpoint, { account: id, sub });
      const mine = [...subs.entries()].filter(([, s]) => s.account === id);
      while (mine.length > MAX_SUBS) subs.delete(mine.shift()[0]);
    },
    async subs(id) { return [...subs.values()].filter((s) => s.account === id).map((s) => s.sub); },
    async dropSub(endpoint) { subs.delete(endpoint); },
    async dropSubsOf(id) { for (const [e, s] of [...subs.entries()]) if (s.account === id) subs.delete(e); },
  };
}

// --- archivio Postgres (Neon) ---------------------------------------------------------------------------------

function pgStore(url) {
  const { Pool } = require('pg');
  const pool = new Pool({ connectionString: url, max: 4, idleTimeoutMillis: 30000 });
  pool.on('error', (e) => console.error('Database:', e.message));
  const q = (text, params) => pool.query(text, params);
  const row = async (text, params) => (await q(text, params)).rows[0] || null;
  const pub = (a) => a && { id: a.id, code: a.code, name: a.name, wins: a.wins, losses: a.losses };
  return {
    kind: 'postgres',
    async init() {
      await q(`CREATE TABLE IF NOT EXISTS bb_accounts (id SERIAL PRIMARY KEY, code TEXT UNIQUE NOT NULL, name TEXT NOT NULL,
        token_hash TEXT UNIQUE NOT NULL, wins INT NOT NULL DEFAULT 0, losses INT NOT NULL DEFAULT 0, created TIMESTAMPTZ NOT NULL DEFAULT now())`);
      await q(`CREATE TABLE IF NOT EXISTS bb_links (a INT NOT NULL REFERENCES bb_accounts(id) ON DELETE CASCADE,
        b INT NOT NULL REFERENCES bb_accounts(id) ON DELETE CASCADE, status TEXT NOT NULL, requester INT NOT NULL, PRIMARY KEY (a, b))`);
      await q(`CREATE TABLE IF NOT EXISTS bb_games (id SERIAL PRIMARY KEY, at TIMESTAMPTZ NOT NULL DEFAULT now(), expansion INT NOT NULL,
        names JSONB NOT NULL, winner INT NOT NULL)`);
      await q(`CREATE TABLE IF NOT EXISTS bb_game_players (game INT NOT NULL REFERENCES bb_games(id) ON DELETE CASCADE,
        account INT NOT NULL REFERENCES bb_accounts(id) ON DELETE CASCADE, seat INT NOT NULL, won BOOLEAN NOT NULL, PRIMARY KEY (game, account))`);
      await q('CREATE INDEX IF NOT EXISTS bb_game_players_account ON bb_game_players (account, game DESC)');
      await q(`CREATE TABLE IF NOT EXISTS bb_push (endpoint TEXT PRIMARY KEY, account INT NOT NULL REFERENCES bb_accounts(id) ON DELETE CASCADE,
        sub JSONB NOT NULL, created TIMESTAMPTZ NOT NULL DEFAULT now())`);
      await q('CREATE TABLE IF NOT EXISTS bb_settings (k TEXT PRIMARY KEY, v TEXT NOT NULL)');
    },
    async getSetting(k) { const r = await row('SELECT v FROM bb_settings WHERE k = $1', [k]); return r ? r.v : null; },
    async setSetting(k, v) { await q('INSERT INTO bb_settings (k, v) VALUES ($1, $2) ON CONFLICT (k) DO NOTHING', [k, v]); },
    async create(name, token) {
      for (let i = 0; i < 8; i++) {
        try {
          return pub(await row('INSERT INTO bb_accounts (code, name, token_hash) VALUES ($1, $2, $3) RETURNING *', [newCode(), name, hash(token)]));
        } catch (e) { if (e.code !== '23505') throw e; } // codice già usato: si riprova
      }
      throw new Error('nessun codice libero');
    },
    async byToken(token) { return pub(await row('SELECT * FROM bb_accounts WHERE token_hash = $1', [hash(token)])); },
    async byCode(code) { return pub(await row('SELECT * FROM bb_accounts WHERE code = $1', [code])); },
    async byId(id) { return pub(await row('SELECT * FROM bb_accounts WHERE id = $1', [id])); },
    async rename(id, name) { await q('UPDATE bb_accounts SET name = $2 WHERE id = $1', [id, name]); },
    async link(a, b) { const [x, y] = pair(a, b); return row('SELECT a, b, status, requester FROM bb_links WHERE a = $1 AND b = $2', [x, y]); },
    async setLink(a, b, status, requester) {
      const [x, y] = pair(a, b);
      await q(`INSERT INTO bb_links (a, b, status, requester) VALUES ($1, $2, $3, $4)
        ON CONFLICT (a, b) DO UPDATE SET status = EXCLUDED.status, requester = EXCLUDED.requester`, [x, y, status, requester]);
    },
    async unlink(a, b) { const [x, y] = pair(a, b); await q('DELETE FROM bb_links WHERE a = $1 AND b = $2', [x, y]); },
    async links(id) {
      return (await q(`SELECT o.id, o.code, o.name, l.status, l.requester FROM bb_links l
        JOIN bb_accounts o ON o.id = CASE WHEN l.a = $1 THEN l.b ELSE l.a END WHERE l.a = $1 OR l.b = $1`, [id])).rows;
    },
    async record(game) {
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        const g = (await client.query('INSERT INTO bb_games (expansion, names, winner) VALUES ($1, $2, $3) RETURNING id',
          [game.expansion, JSON.stringify(game.names), game.winner])).rows[0];
        for (const p of game.players) {
          await client.query('INSERT INTO bb_game_players (game, account, seat, won) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [g.id, p.account, p.seat, p.won]);
          await client.query(`UPDATE bb_accounts SET ${p.won ? 'wins = wins + 1' : 'losses = losses + 1'} WHERE id = $1`, [p.account]);
        }
        await client.query('COMMIT');
      } catch (e) {
        await client.query('ROLLBACK');
        throw e;
      } finally {
        client.release();
      }
    },
    async history(id) {
      return (await q(`SELECT g.at, g.expansion, g.names, g.winner, p.seat, p.won FROM bb_game_players p JOIN bb_games g ON g.id = p.game
        WHERE p.account = $1 ORDER BY g.id DESC LIMIT $2`, [id, HISTORY])).rows.map((r) => ({ ...r, at: new Date(r.at).toISOString() }));
    },
    async addSub(id, endpoint, sub) {
      await q(`INSERT INTO bb_push (endpoint, account, sub) VALUES ($1, $2, $3)
        ON CONFLICT (endpoint) DO UPDATE SET account = EXCLUDED.account, sub = EXCLUDED.sub, created = now()`, [endpoint, id, JSON.stringify(sub)]);
      await q(`DELETE FROM bb_push WHERE account = $1 AND endpoint NOT IN
        (SELECT endpoint FROM bb_push WHERE account = $1 ORDER BY created DESC LIMIT $2)`, [id, MAX_SUBS]);
    },
    async subs(id) { return (await q('SELECT sub FROM bb_push WHERE account = $1', [id])).rows.map((r) => r.sub); },
    async dropSub(endpoint) { await q('DELETE FROM bb_push WHERE endpoint = $1', [endpoint]); },
    async dropSubsOf(id) { await q('DELETE FROM bb_push WHERE account = $1', [id]); },
  };
}

// --- servizio -------------------------------------------------------------------------------------------------

// `hooks` dal server delle stanze: send(conn, msg), cleanName(name), roomOf(conn) -> {code, playing} | null.
function createAccounts(hooks) {
  const url = process.env.DATABASE_URL || '';
  const store = url ? pgStore(url) : memoryStore();
  const online = new Map(); // account id -> Set(conn)
  let push = null; // web-push configurato
  let vapidPublic = '';
  let ready = null;

  async function setupPush() {
    let webpush;
    try { webpush = require('web-push'); } catch (e) { return; }
    let pubKey = process.env.VAPID_PUBLIC_KEY || (await store.getSetting('vapid_public'));
    let privKey = process.env.VAPID_PRIVATE_KEY || (await store.getSetting('vapid_private'));
    if (!pubKey || !privKey) {
      const keys = webpush.generateVAPIDKeys();
      await store.setSetting('vapid_public', keys.publicKey);
      await store.setSetting('vapid_private', keys.privateKey);
      // un altro avvio contemporaneo puo' averle gia' scritte: vincono quelle nel database
      pubKey = (await store.getSetting('vapid_public')) || keys.publicKey;
      privKey = (await store.getSetting('vapid_private')) || keys.privateKey;
    }
    webpush.setVapidDetails(process.env.VAPID_SUBJECT || 'https://rokolam.github.io/big-beng/', pubKey, privKey);
    vapidPublic = pubKey;
    push = webpush;
  }

  function start() {
    if (!ready) {
      ready = store.init().then(setupPush).then(() => console.log('Account: archivio ' + store.kind + (push ? ', notifiche attive' : '')))
        .catch((e) => { console.error('Account non disponibili:', e.message); ready = null; throw e; });
    }
    return ready;
  }

  const isOnline = (id) => online.has(id) && online.get(id).size > 0;
  const sendAll = (id, msg) => { for (const c of online.get(id) || []) hooks.send(c, msg); };

  async function notify(id, title, body, data) {
    if (!push) return 0;
    let sent = 0;
    for (const sub of await store.subs(id)) {
      try {
        await push.sendNotification(sub, JSON.stringify({ title, body, data }), { TTL: 3600, urgency: 'high' });
        sent++;
      } catch (e) {
        if (e.statusCode === 404 || e.statusCode === 410) await store.dropSub(sub.endpoint); // iscrizione scaduta
        else console.error('Notifica non inviata:', e.statusCode || e.message);
      }
    }
    return sent;
  }

  async function friendsOf(id) {
    return (await store.links(id)).map((l) => ({ code: l.code, name: l.name, online: l.status === 'friend' && isOnline(l.id),
      state: l.status === 'friend' ? 'friend' : (l.requester === id ? 'out' : 'in') }));
  }

  async function sendFriends(id) {
    if (!isOnline(id)) return;
    sendAll(id, { t: 'friends', list: await friendsOf(id) });
  }

  async function me(conn, extra) {
    const a = await store.byId(conn.account);
    if (!a) return;
    hooks.send(conn, { t: 'me', code: a.code, name: a.name, wins: a.wins, losses: a.losses, vapid: vapidPublic, ...(extra || {}) });
  }

  async function attach(conn, a) {
    if (conn.account && conn.account !== a.id) detach(conn);
    conn.account = a.id;
    if (!online.has(a.id)) online.set(a.id, new Set());
    const was = isOnline(a.id);
    online.get(a.id).add(conn);
    if (!was) for (const f of await store.links(a.id)) if (f.status === 'friend') sendFriends(f.id);
  }

  function detach(conn) {
    const id = conn.account;
    if (!id) return;
    conn.account = 0;
    const set = online.get(id);
    if (!set) return;
    set.delete(conn);
    if (set.size === 0) {
      online.delete(id);
      store.links(id).then((ls) => ls.forEach((f) => { if (f.status === 'friend') sendFriends(f.id); })).catch(() => {});
    }
  }

  const err = (conn, code, text) => hooks.send(conn, { t: 'error', code, text });

  // Amicizie, inviti e registrazioni non si spammano: raffica di 6, poi uno al secondo per collegamento.
  function slow(conn) {
    const now = Date.now();
    conn.accountTokens = Math.min(6, (conn.accountTokens === undefined ? 6 : conn.accountTokens) + (now - (conn.accountAt || now)) / 1000);
    conn.accountAt = now;
    if (conn.accountTokens < 1) {
      err(conn, 'account_rate', 'Piano: aspetta un attimo e riprova.');
      return true;
    }
    conn.accountTokens -= 1;
    return false;
  }

  async function handle(conn, m) {
    try {
      await start();
    } catch (e) {
      return err(conn, 'no_accounts', 'Account non disponibili in questo momento: riprova tra poco.');
    }
    const t = m.t;
    if (t === 'register') {
      if (slow(conn)) return;
      const token = crypto.randomBytes(24).toString('hex');
      const a = await store.create(hooks.cleanName(m.name), token);
      await attach(conn, a);
      return me(conn, { token });
    }
    if (t === 'hello') {
      const a = typeof m.token === 'string' && m.token.length >= 16 ? await store.byToken(m.token) : null;
      if (!a) return err(conn, 'bad_account', 'Account non trovato su questo telefono: ne crei uno nuovo.');
      await attach(conn, a);
      await me(conn);
      return sendFriends(a.id);
    }
    const id = conn.account;
    if (!id) return err(conn, 'no_account', 'Prima entra col tuo account.');
    switch (t) {
      case 'rename': {
        await store.rename(id, hooks.cleanName(m.name));
        await me(conn);
        for (const f of await store.links(id)) sendFriends(f.id);
        return;
      }
      case 'friends':
        return sendFriends(id);
      case 'friend_add': {
        if (slow(conn)) return;
        const code = String(m.code || '').toUpperCase().replace(/[^A-Z]/g, '').slice(0, CODE_LEN);
        const other = code.length === CODE_LEN ? await store.byCode(code) : null;
        if (!other) return err(conn, 'no_friend', 'Nessun giocatore con questo codice amico.');
        if (other.id === id) return err(conn, 'self_friend', 'Questo è il tuo codice: dallo ai tuoi amici.');
        const l = await store.link(id, other.id);
        if (l && l.status === 'friend') return sendFriends(id);
        if ((await store.links(id)).length >= MAX_FRIENDS) return err(conn, 'many_friends', 'Hai già 100 amici e richieste.');
        const mine = await store.byId(id);
        if (l && l.status === 'pending' && l.requester === other.id) {
          await store.setLink(id, other.id, 'friend', other.id); // lui l'aveva già chiesta: siete amici
          sendAll(other.id, { t: 'friend_news', kind: 'accepted', name: mine.name, code: mine.code });
          notify(other.id, 'BIG BENG!', mine.name + ' ha accettato la tua amicizia', { kind: 'friend' });
        } else if (!l) {
          await store.setLink(id, other.id, 'pending', id);
          sendAll(other.id, { t: 'friend_news', kind: 'request', name: mine.name, code: mine.code });
          notify(other.id, 'BIG BENG!', mine.name + ' vuole essere tuo amico', { kind: 'friend' });
        }
        await sendFriends(id);
        return sendFriends(other.id);
      }
      case 'friend_accept': {
        const other = await store.byCode(String(m.code || '').toUpperCase());
        const l = other ? await store.link(id, other.id) : null;
        if (!l || l.status !== 'pending' || l.requester === id) return sendFriends(id);
        await store.setLink(id, other.id, 'friend', other.id);
        const mine = await store.byId(id);
        sendAll(other.id, { t: 'friend_news', kind: 'accepted', name: mine.name, code: mine.code });
        notify(other.id, 'BIG BENG!', mine.name + ' ha accettato la tua amicizia', { kind: 'friend' });
        await sendFriends(id);
        return sendFriends(other.id);
      }
      case 'friend_remove': {
        const other = await store.byCode(String(m.code || '').toUpperCase());
        if (!other) return sendFriends(id);
        await store.unlink(id, other.id);
        await sendFriends(id);
        return sendFriends(other.id);
      }
      case 'invite': {
        if (slow(conn)) return;
        const room = hooks.roomOf(conn);
        if (!room) return err(conn, 'no_room_invite', 'Entra in una stanza per invitare un amico.');
        const other = await store.byCode(String(m.code || '').toUpperCase());
        const l = other ? await store.link(id, other.id) : null;
        if (!l || l.status !== 'friend') return err(conn, 'not_friend', 'Puoi invitare solo i tuoi amici.');
        const mine = await store.byId(id);
        sendAll(other.id, { t: 'invite', name: mine.name, from: mine.code, room: room.code, playing: room.playing });
        const pushed = await notify(other.id, 'BIG BENG!', mine.name + ' ti invita a giocare: stanza ' + room.code,
          { kind: 'invite', room: room.code });
        return hooks.send(conn, { t: 'invited', code: other.code, name: other.name, online: isOnline(other.id), pushed });
      }
      case 'history': {
        const a = await store.byId(id);
        return hooks.send(conn, { t: 'history', wins: a.wins, losses: a.losses, games: await store.history(id) });
      }
      case 'push_sub': {
        const sub = m.sub;
        const endpoint = sub && typeof sub.endpoint === 'string' ? sub.endpoint : '';
        if (!/^https:\/\//.test(endpoint) || endpoint.length > 1000 || !sub.keys || typeof sub.keys.p256dh !== 'string' || typeof sub.keys.auth !== 'string') {
          return err(conn, 'bad_push', 'Iscrizione alle notifiche non valida.');
        }
        await store.addSub(id, endpoint, { endpoint, keys: { p256dh: sub.keys.p256dh.slice(0, 200), auth: sub.keys.auth.slice(0, 100) } });
        return hooks.send(conn, { t: 'push_ok' });
      }
      case 'push_off':
        await store.dropSubsOf(id);
        return hooks.send(conn, { t: 'push_ok', off: true });
      case 'push_test':
        if (slow(conn)) return;
        return hooks.send(conn, { t: 'push_tested', sent: await notify(id, 'BIG BENG!', 'Le notifiche funzionano', { kind: 'test' }) });
    }
  }

  // Fine partita (riferita dalla guida): una riga di storico per chi aveva un account al tavolo.
  async function recordGame(game) {
    if (!game.players.length) return;
    await start();
    await store.record(game);
    for (const p of game.players) {
      for (const c of online.get(p.account) || []) me(c);
    }
  }

  return { start, handle, detach, recordGame, notify, store, isOnline, VERBS: new Set(['register', 'hello', 'rename', 'friends',
    'friend_add', 'friend_accept', 'friend_remove', 'invite', 'history', 'push_sub', 'push_off', 'push_test']) };
}

module.exports = { createAccounts, memoryStore, hash };
