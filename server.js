const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const amqp = require('amqplib');
const {
  makeMessage, roomNameProblem, usernameProblem, setUpRoom, publishMessage, createServiceClient,
  ROSTER_EXCHANGE, HEARTBEAT_MS,
} = require('./lib/common');

const AMQP_PORT = process.argv[2] || 5672;
const WEB_PORT = process.env.WEB_PORT || 3000;

const app = express();
app.use(express.static('public'));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

let conn;
let service; // one shared request/reply client (logins + history) for all browsers
let shuttingDown = false;
const activeSessions = new Set(); // sessionIds of browsers currently in a room (to sign out on shutdown)

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

wss.on('connection', (ws) => {
  let ch = null;
  let user = null; // set only after a successful login, so a browser cannot pick someone else's name
  let room = null;
  let joining = false;
  let sessionId = null;
  let heartbeatTimer = null;

  // Leave the online list: stop the heartbeat and tell the chat service (once)
  async function signOut() {
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    heartbeatTimer = null;
    if (!sessionId) return;
    const id = sessionId;
    sessionId = null;
    activeSessions.delete(id);
    await service.leaveRoom(id);
  }

  ws.on('message', async (raw) => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch { return; }

    if (data.type === 'join' && !ch && !joining) {
      const name = String(data.user || '').trim();
      const password = String(data.password || '');
      room = String(data.room || '').trim();
      if (!name || !room || !password) {
        send(ws, { type: 'error', text: 'Username, password and room are required.' });
        return;
      }
      const problem = usernameProblem(name) || roomNameProblem(room);
      if (problem) {
        send(ws, { type: 'error', text: problem });
        return;
      }
      joining = true; // ignore repeated Join clicks while logging in
      try {
        const result = await service.login(name, password);
        if (result === null) {
          send(ws, { type: 'error', text: 'Cannot log in right now: the chat service is not running.' });
          return;
        }
        if (!result.ok) {
          send(ws, { type: 'error', text: result.error });
          return;
        }
        user = result.user; // the name as registered
        sessionId = result.sessionId;
        activeSessions.add(sessionId);
        heartbeatTimer = setInterval(() => { if (sessionId) service.heartbeat(sessionId, user, room); }, HEARTBEAT_MS);

        ch = await conn.createChannel();
        // The browser may have closed the tab while the channel was being created.
        // Close the channel straight away so it isn't left open on the broker.
        if (ws.readyState !== 1) {
          await ch.close().catch(() => {});
          ch = null;
          await signOut();
          return;
        }
        const queue = await setUpRoom(ch, room);

        // Listen first, then fetch history. Live messages are held back until the
        // history has been sent, so the browser receives everything in order.
        let held = [];
        const forward = (m) => (m.roster
          ? send(ws, { type: 'online', users: m.roster })
          : send(ws, { type: 'message', id: m.id, user: m.user, text: m.text, ts: m.ts }));
        await ch.consume(queue, (msg) => {
          if (!msg) return; // consumer cancelled by the broker
          let m;
          try { m = JSON.parse(msg.content.toString()); } catch { return; }
          if (msg.fields.exchange === ROSTER_EXCHANGE) {
            if (!Array.isArray(m.users)) return;
            m = { roster: m.users };
          }
          if (held) held.push(m); else forward(m);
        }, { noAck: true });
        const joinedRoom = await service.joinRoom(sessionId, room);
        send(ws, { type: 'joined', user, room, created: result.created });

        const earlier = await service.fetchHistory(room);
        send(ws, { type: 'history', available: earlier !== null, messages: earlier || [] });
        if (joinedRoom && joinedRoom.ok) send(ws, { type: 'online', users: joinedRoom.users });
        const waiting = held;
        held = null;
        waiting.forEach(forward);
      } catch (err) {
        ch = null;
        await signOut();
        send(ws, { type: 'error', text: 'Could not join room: ' + err.message });
      } finally {
        joining = false;
      }
    } else if (data.type === 'message' && ch && user) {
      const text = String(data.text || '').trim();
      if (!text) return;
      if (text.length > 2000) return; // keep messages a sensible size
      publishMessage(ch, room, makeMessage(user, text)); // always the logged-in name, never one sent by the browser
    }
  });

  ws.on('error', () => { /* 'close' fires next and cleans up */ });

  // Tab closed or browser left: close this user's channel (their temporary queue goes with it)
  ws.on('close', () => {
    if (shuttingDown) return; // shutdown() signs everyone out itself
    signOut();
    if (ch) ch.close().catch(() => {});
    ch = null;
  });
});

// Stop the server cleanly: tell browsers, stop accepting connections, close RabbitMQ.
async function shutdown(reason, exitCode = 0) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`\nShutting down (${reason})...`);

  // Take every browser off the online lists before disconnecting
  await Promise.all([...activeSessions].map((id) => service.leaveRoom(id)));
  for (const ws of wss.clients) {
    send(ws, { type: 'error', text: 'The chat server is shutting down.' });
    ws.close(1001, 'Server shutting down');
  }
  wss.close();
  server.close();
  // Closing the connection also closes any channels that are still open
  try { if (conn) await conn.close(); } catch { /* already closed */ }

  console.log('Disconnected from RabbitMQ cleanly.');
  process.exit(exitCode);
}

process.on('SIGINT', () => shutdown('Ctrl+C'));
process.on('SIGTERM', () => shutdown('terminated'));
process.on('SIGHUP', () => shutdown('terminal closed'));

amqp.connect(`amqp://localhost:${AMQP_PORT}`)
  .then(async (c) => {
    conn = c;
    conn.on('error', () => { /* reported by 'close' below */ });
    conn.on('close', () => {
      if (shuttingDown) return;
      conn = null;
      shutdown('lost connection to RabbitMQ', 1);
    });
    service = await createServiceClient(conn);
    server.listen(WEB_PORT, () => {
      console.log(`Chat GUI running at http://localhost:${WEB_PORT}`);
    });
  })
  .catch((err) => {
    console.error('Could not connect to RabbitMQ:', err.message);
    process.exit(1);
  });
