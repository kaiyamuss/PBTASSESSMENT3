// Chat service: the one program that owns the database. It
//   1. saves every chat message (message history), and answers "recent messages for room X";
//   2. handles logins: creates an account the first time a username is used,
//      and checks the password every time after that;
//   3. tracks who is online in each room, and allows each account to be logged in only once.
// Run it with:  npm.cmd run service   (or: node service.js [port])
const path = require('node:path');
const crypto = require('node:crypto');
const { promisify } = require('node:util');
const amqp = require('amqplib');
const {
  ARCHIVE_EXCHANGE, HISTORY_QUEUE, HISTORY_REQUESTS, AUTH_REQUESTS, HISTORY_LIMIT, usernameProblem,
  PRESENCE_REQUESTS, ROSTER_EXCHANGE, HEARTBEAT_MS, PRESENCE_TIMEOUT_MS,
} = require('./lib/common');

let DatabaseSync;
try {
  ({ DatabaseSync } = require('node:sqlite')); // built into Node.js 22.13+, no install needed
} catch {
  console.error('The chat service needs Node.js 22.13 or newer (for the built-in SQLite database).');
  process.exit(1);
}

const scrypt = promisify(crypto.scrypt);
const port = process.argv[2] || 5672;
const DB_FILE = process.env.HISTORY_DB || path.join(__dirname, 'chat-history.db');

// ---------- Database ----------
const db = new DatabaseSync(DB_FILE);
db.exec(`
  CREATE TABLE IF NOT EXISTS messages (
    seq  INTEGER PRIMARY KEY AUTOINCREMENT, -- order the messages arrived in
    id   TEXT UNIQUE NOT NULL,              -- message id, so a redelivered message is not saved twice
    room TEXT NOT NULL,
    user TEXT NOT NULL,
    text TEXT NOT NULL,
    ts   INTEGER NOT NULL                   -- time the sender sent it (ms since 1970)
  );
  CREATE INDEX IF NOT EXISTS idx_messages_room ON messages(room, seq);

  CREATE TABLE IF NOT EXISTS accounts (
    username      TEXT PRIMARY KEY COLLATE NOCASE, -- NOCASE: "Alice" and "alice" are the same account
    password_hash TEXT NOT NULL,                   -- "scrypt$<salt>$<hash>", never the password itself
    created       INTEGER NOT NULL
  );
`);
const insertMessage = db.prepare(
  'INSERT OR IGNORE INTO messages (id, room, user, text, ts) VALUES (?, ?, ?, ?, ?)'
);
const recentMessages = db.prepare(
  'SELECT id, user, text, ts FROM messages WHERE room = ? ORDER BY seq DESC LIMIT ?'
);
const findAccount = db.prepare('SELECT username, password_hash FROM accounts WHERE username = ?');
const insertAccount = db.prepare(
  'INSERT INTO accounts (username, password_hash, created) VALUES (?, ?, ?)'
);

// ---------- Message history ----------
function saveMessage(room, m) {
  if (typeof m.id !== 'string' || typeof m.user !== 'string' || typeof m.text !== 'string') return false;
  insertMessage.run(m.id, room, m.user, m.text, Number(m.ts) || Date.now());
  return true;
}

function getHistory(room, limit) {
  return recentMessages.all(room, limit).reverse(); // newest N, returned oldest first
}

// ---------- Accounts ----------
// scrypt is a password-hashing function designed to be slow, so a stolen
// database cannot be brute-forced quickly. A random salt per account means two
// people with the same password still get different hashes.
async function hashPassword(password) {
  const salt = crypto.randomBytes(16);
  const hash = await scrypt(password, salt, 64);
  return `scrypt$${salt.toString('hex')}$${hash.toString('hex')}`;
}

async function checkPassword(password, stored) {
  const [scheme, saltHex, hashHex] = stored.split('$');
  if (scheme !== 'scrypt') return false;
  const expected = Buffer.from(hashHex, 'hex');
  const actual = await scrypt(password, Buffer.from(saltHex, 'hex'), expected.length);
  return crypto.timingSafeEqual(actual, expected); // constant-time comparison
}

// Slow down password guessing: after 5 wrong passwords, the account is locked for 1 minute
const MAX_FAILURES = 5;
const LOCK_MS = 60 * 1000;
const failures = new Map(); // lower-case username -> { count, lockedUntil }

// ---------- Presence (who is online) ----------
// Kept in memory: after a restart, the online lists are rebuilt from heartbeats.
const sessions = new Map();     // sessionId -> { user, key, room, lastSeen }
const sessionByUser = new Map(); // lower-case username -> sessionId (one login per account)
let announce = () => {};         // set once RabbitMQ is connected: publishes a room's online list

function isOnline(key) {
  const id = sessionByUser.get(key);
  return Boolean(id && sessions.has(id));
}

function startSession(user) {
  const sessionId = crypto.randomUUID();
  const key = user.toLowerCase();
  sessions.set(sessionId, { user, key, room: null, lastSeen: Date.now() });
  sessionByUser.set(key, sessionId);
  return sessionId;
}

function endSession(sessionId) {
  const s = sessions.get(sessionId);
  if (!s) return;
  sessions.delete(sessionId);
  if (sessionByUser.get(s.key) === sessionId) sessionByUser.delete(s.key);
  if (s.room) announce(s.room);
}

function onlineIn(room) {
  const users = [];
  for (const s of sessions.values()) if (s.room === room) users.push(s.user);
  return users.sort((a, b) => a.localeCompare(b));
}

function joinRoom(sessionId, room) {
  const s = sessions.get(sessionId);
  if (!s) return { ok: false, error: 'Session expired. Please log in again.' };
  s.lastSeen = Date.now();
  const previous = s.room;
  s.room = String(room);
  if (previous && previous !== s.room) announce(previous);
  announce(s.room);
  return { ok: true, users: onlineIn(s.room) };
}

function heartbeat(sessionId, user, room) {
  const s = sessions.get(sessionId);
  if (s) {
    s.lastSeen = Date.now();
    return;
  }
  // Unknown session: the service was restarted. Re-adopt it from the heartbeat,
  // unless that account has since logged in somewhere else.
  if (typeof user !== 'string' || typeof room !== 'string' || usernameProblem(user)) return;
  const key = user.toLowerCase();
  if (isOnline(key)) return;
  sessions.set(sessionId, { user, key, room, lastSeen: Date.now() });
  sessionByUser.set(key, sessionId);
  announce(room);
}

// Remove users whose client stopped sending heartbeats (crashed or force-closed)
function removeSilentSessions() {
  const cutoff = Date.now() - PRESENCE_TIMEOUT_MS;
  for (const [id, s] of sessions) {
    if (s.lastSeen < cutoff) {
      console.log(`${s.user} timed out (no heartbeat)`);
      endSession(id);
    }
  }
}

async function login(user, password) {
  user = String(user || '').trim();
  password = String(password || '');
  const problem = usernameProblem(user);
  if (problem) return { ok: false, error: problem };

  const key = user.toLowerCase();
  const f = failures.get(key);
  if (f && f.lockedUntil > Date.now()) {
    const secs = Math.ceil((f.lockedUntil - Date.now()) / 1000);
    return { ok: false, error: `Too many wrong passwords. Try again in ${secs} seconds.` };
  }

  const account = findAccount.get(user);
  if (!account) {
    // First time this name is used: create the account (the name is now taken)
    if (password.length < 6) return { ok: false, error: 'Choose a password of at least 6 characters.' };
    if (password.length > 200) return { ok: false, error: 'Password is too long.' };
    try {
      insertAccount.run(user, await hashPassword(password), Date.now());
    } catch {
      // Someone else created the same name at the same moment
      return { ok: false, error: 'That username was just taken. Please try again.' };
    }
    console.log(`New account created: ${user}`);
    return { ok: true, user, created: true, sessionId: startSession(user) };
  }

  if (await checkPassword(password, account.password_hash)) {
    failures.delete(key);
    // One login per account: refuse if this account is already online somewhere
    if (isOnline(key)) {
      return { ok: false, error: `${account.username} is already logged in somewhere else.` };
    }
    // Name as it was registered, e.g. "alice" -> "Alice"
    return { ok: true, user: account.username, created: false, sessionId: startSession(account.username) };
  }

  const count = (f ? f.count : 0) + 1;
  if (count >= MAX_FAILURES) {
    failures.set(key, { count: 0, lockedUntil: Date.now() + LOCK_MS });
    return { ok: false, error: 'Too many wrong passwords. Try again in 60 seconds.' };
  }
  failures.set(key, { count, lockedUntil: 0 });
  return { ok: false, error: 'Wrong password for that username (or the name is taken by someone else).' };
}

// ---------- RabbitMQ ----------
let conn = null;
let shuttingDown = false;

async function shutdown(reason, exitCode = 0) {
  if (shuttingDown) return;
  shuttingDown = true;
  try { if (conn) await conn.close(); } catch { /* already closed */ }
  db.close();
  console.log(`Chat service stopped (${reason}).`);
  process.exit(exitCode);
}
process.on('SIGINT', () => shutdown('Ctrl+C'));
process.on('SIGTERM', () => shutdown('terminated'));
process.on('SIGHUP', () => shutdown('terminal closed'));

function reply(ch, msg, body) {
  if (!msg.properties.replyTo) return;
  ch.sendToQueue(msg.properties.replyTo, Buffer.from(JSON.stringify(body)), {
    correlationId: msg.properties.correlationId,
  });
}

async function main() {
  conn = await amqp.connect(`amqp://localhost:${port}`);
  conn.on('error', () => {});
  conn.on('close', () => { if (!shuttingDown) { conn = null; shutdown('lost connection to RabbitMQ', 1); } });

  const ch = await conn.createChannel();
  await ch.prefetch(50);

  // 1. Save archived messages. Manual acknowledgement: a message is only removed
  //    from the durable queue after it has been written to the database.
  await ch.assertExchange(ARCHIVE_EXCHANGE, 'fanout', { durable: true });
  await ch.assertQueue(HISTORY_QUEUE, { durable: true });
  await ch.bindQueue(HISTORY_QUEUE, ARCHIVE_EXCHANGE, '');
  await ch.consume(HISTORY_QUEUE, (msg) => {
    if (!msg) return;
    try {
      const m = JSON.parse(msg.content.toString());
      // The room is the exchange the message was originally published to
      saveMessage(msg.fields.exchange, m);
    } catch { /* not valid JSON: skip it */ }
    ch.ack(msg);
  });

  // 2. Answer history requests
  await ch.assertQueue(HISTORY_REQUESTS, { durable: false });
  await ch.consume(HISTORY_REQUESTS, (msg) => {
    if (!msg) return;
    let body = [];
    try {
      const { room, limit } = JSON.parse(msg.content.toString());
      const n = Math.min(Math.max(Number(limit) || HISTORY_LIMIT, 1), 200);
      body = getHistory(String(room), n);
    } catch { /* bad request: reply with an empty list */ }
    reply(ch, msg, body);
    ch.ack(msg);
  });

  // 3. Answer login requests
  await ch.assertQueue(AUTH_REQUESTS, { durable: false });
  await ch.consume(AUTH_REQUESTS, async (msg) => {
    if (!msg) return;
    let body;
    try {
      const { action, user, password } = JSON.parse(msg.content.toString());
      body = action === 'login' ? await login(user, password) : { ok: false, error: 'Unknown request.' };
    } catch {
      body = { ok: false, error: 'Bad login request.' };
    }
    reply(ch, msg, body);
    ch.ack(msg);
  });

  // 4. Presence: join / heartbeat / leave
  await ch.assertExchange(ROSTER_EXCHANGE, 'direct', { durable: false });
  announce = (room) => {
    const body = JSON.stringify({ room, users: onlineIn(room) });
    ch.publish(ROSTER_EXCHANGE, room, Buffer.from(body));
  };
  await ch.assertQueue(PRESENCE_REQUESTS, { durable: false });
  await ch.consume(PRESENCE_REQUESTS, (msg) => {
    if (!msg) return;
    let body = null;
    try {
      const { action, sessionId, user, room } = JSON.parse(msg.content.toString());
      if (action === 'join') body = joinRoom(sessionId, room);
      else if (action === 'leave') { endSession(sessionId); body = { ok: true }; }
      else if (action === 'heartbeat') heartbeat(sessionId, user, room);
    } catch { body = { ok: false, error: 'Bad presence request.' }; }
    if (body) reply(ch, msg, body);
    ch.ack(msg);
  });
  setInterval(removeSilentSessions, Math.min(HEARTBEAT_MS, 1000)).unref();

  console.log(`Chat service running (history + logins + online list). Database: ${DB_FILE}`);
}

main().catch((err) => {
  console.error('Chat service could not start:', err.message);
  process.exit(1);
});
