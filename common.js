// Code shared by the command-line client (chat.js), the web bridge (server.js)
// and the chat service (service.js). Keeping it in one place means the clients
// cannot drift apart, a cost of the bridge we identified in Assessment 2.
const crypto = require('node:crypto');

// Names of the RabbitMQ objects used by the chat service. The prefix can be
// changed with the CHAT_NS environment variable (the automated tests use their
// own prefix so they never touch the real history or accounts).
const NS = process.env.CHAT_NS || 'chat';
const ARCHIVE_EXCHANGE = `${NS}.archive`;          // every room forwards a copy of its messages here
const HISTORY_QUEUE = `${NS}.history`;             // durable queue the chat service saves from
const HISTORY_REQUESTS = `${NS}.history.requests`; // clients ask for recent messages here
const AUTH_REQUESTS = `${NS}.auth.requests`;       // clients log in here
const PRESENCE_REQUESTS = `${NS}.presence.requests`; // clients say joined / still here / left
const ROSTER_EXCHANGE = `${NS}.roster`;            // service announces each room's online list (routing key = room)

const HISTORY_LIMIT = 50;
const REQUEST_TIMEOUT_MS = Number(process.env.HISTORY_TIMEOUT_MS) || 2000;

// Presence: clients send a "still here" heartbeat every HEARTBEAT_MS. If the service
// hears nothing for PRESENCE_TIMEOUT_MS (e.g. the client crashed or its window was
// force-closed), the user is taken off the online list.
const HEARTBEAT_MS = Number(process.env.PRESENCE_HEARTBEAT_MS) || 5000;
const PRESENCE_TIMEOUT_MS = Number(process.env.PRESENCE_TIMEOUT_MS) || 15000;

// Build a chat message. The id lets clients drop a message they have already
// shown (e.g. one that arrives both in the history and live at the moment of joining).
function makeMessage(user, text) {
  return { id: crypto.randomUUID(), user, text, ts: Date.now() };
}

// Room names become exchange names, so block the ones RabbitMQ reserves
// ("amq.") and the ones the chat service uses.
function roomNameProblem(room) {
  if (!room) return 'Room name is required.';
  if (room.length > 100) return 'Room name is too long (100 characters max).';
  if (room.startsWith('amq.') || room.startsWith(`${NS}.`)) {
    return `Room names cannot start with "amq." or "${NS}.".`;
  }
  return null;
}

// Usernames: 1-20 letters, numbers, _ or -. Keeps names readable and stops
// look-alike tricks with spaces or invisible characters.
function usernameProblem(user) {
  if (!user) return 'Username is required.';
  if (!/^[A-Za-z0-9_-]{1,20}$/.test(user)) {
    return 'Usernames can only use letters, numbers, _ and - (20 characters max).';
  }
  return null;
}

// Join a room on the given channel: declare the room's fanout exchange, forward a
// copy of everything sent to it into the archive, and give this user a temporary queue.
async function setUpRoom(ch, room) {
  await ch.assertExchange(room, 'fanout', { durable: false });

  // Archive: a durable exchange and durable queue, so messages are kept even
  // if the chat service is not running at the moment they are sent.
  await ch.assertExchange(ARCHIVE_EXCHANGE, 'fanout', { durable: true });
  await ch.assertQueue(HISTORY_QUEUE, { durable: true });
  await ch.bindQueue(HISTORY_QUEUE, ARCHIVE_EXCHANGE, '');
  await ch.bindExchange(ARCHIVE_EXCHANGE, room, ''); // room -> archive (exchange-to-exchange binding)

  const q = await ch.assertQueue('', { exclusive: true });
  await ch.bindQueue(q.queue, room, '');

  // Online-list updates for this room arrive on the same queue, from a separate
  // exchange, so they are never mixed into the room's chat history.
  await ch.assertExchange(ROSTER_EXCHANGE, 'direct', { durable: false });
  await ch.bindQueue(q.queue, ROSTER_EXCHANGE, room);
  return q.queue;
}

// Publish a chat message to a room. persistent: true means RabbitMQ writes the
// archived copy to disk, so it survives a broker restart while waiting to be saved.
function publishMessage(ch, room, message) {
  return ch.publish(room, '', Buffer.from(JSON.stringify(message)), {
    persistent: true,
    contentType: 'application/json',
  });
}

// Request/reply ("RPC") over RabbitMQ: send a request to a service queue and wait
// for the answer on a private reply queue. Resolves with the reply, or with null
// if the chat service did not answer in time.
async function createServiceClient(conn) {
  const ch = await conn.createChannel();
  const { queue: replyQueue } = await ch.assertQueue('', { exclusive: true });
  const waiting = new Map(); // correlationId -> resolve function

  await ch.consume(replyQueue, (msg) => {
    if (!msg) return;
    const resolve = waiting.get(msg.properties.correlationId);
    if (!resolve) return; // a late reply after we gave up waiting
    waiting.delete(msg.properties.correlationId);
    try { resolve(JSON.parse(msg.content.toString())); } catch { resolve(null); }
  }, { noAck: true });

  function call(queue, payload, timeoutMs = REQUEST_TIMEOUT_MS) {
    return new Promise((resolve) => {
      const correlationId = crypto.randomUUID();
      const timer = setTimeout(() => {
        waiting.delete(correlationId);
        resolve(null); // chat service is not running
      }, timeoutMs);
      waiting.set(correlationId, (result) => {
        clearTimeout(timer);
        resolve(result);
      });
      ch.sendToQueue(queue, Buffer.from(JSON.stringify(payload)), {
        correlationId,
        replyTo: replyQueue,
        expiration: String(timeoutMs), // drop the request if nobody picks it up in time
      });
    });
  }

  return {
    // Recent messages for a room: an array, or null if unavailable
    async fetchHistory(room, limit = HISTORY_LIMIT) {
      const result = await call(HISTORY_REQUESTS, { room, limit });
      return Array.isArray(result) ? result : null;
    },
    // Log in (creating the account on first use).
    // Resolves { ok: true, user, created, sessionId } / { ok: false, error } / null if unavailable
    // Presence. join/leave wait for the service's answer; join returns { ok, users } (the room's online list).
    joinRoom(sessionId, room) {
      return call(PRESENCE_REQUESTS, { action: 'join', sessionId, room });
    },
    leaveRoom(sessionId) {
      return call(PRESENCE_REQUESTS, { action: 'leave', sessionId }, 1000);
    },
    // Heartbeat: fire and forget. It carries the user and room so that a restarted
    // service can rebuild its online lists from the heartbeats it receives.
    heartbeat(sessionId, user, room) {
      ch.sendToQueue(PRESENCE_REQUESTS, Buffer.from(JSON.stringify({ action: 'heartbeat', sessionId, user, room })), {
        expiration: String(HEARTBEAT_MS * 2),
      });
    },
    login(user, password) {
      // Allow longer than history: password checking is deliberately slow (see service.js)
      return call(AUTH_REQUESTS, { action: 'login', user, password }, Math.max(REQUEST_TIMEOUT_MS, 5000));
    },
    close() { return ch.close().catch(() => {}); },
  };
}

module.exports = {
  NS, ARCHIVE_EXCHANGE, HISTORY_QUEUE, HISTORY_REQUESTS, AUTH_REQUESTS, HISTORY_LIMIT,
  PRESENCE_REQUESTS, ROSTER_EXCHANGE, HEARTBEAT_MS, PRESENCE_TIMEOUT_MS,
  makeMessage, roomNameProblem, usernameProblem, setUpRoom, publishMessage, createServiceClient,
};
