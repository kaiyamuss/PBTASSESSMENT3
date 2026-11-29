const amqp = require('amqplib');
const readline = require('readline');
const {
  makeMessage, roomNameProblem, usernameProblem, setUpRoom, publishMessage, createServiceClient,
  ROSTER_EXCHANGE, HEARTBEAT_MS,
} = require('./lib/common');

const username = process.argv[2];
const port = process.argv[3] || 5672;
const room = process.argv[4] || 'room';

if (!username) {
  console.log('Usage: node chat.js <username> [port] [room]');
  process.exit(1);
}
const problem = usernameProblem(username) || roomNameProblem(room);
if (problem) {
  console.log(problem);
  process.exit(1);
}

let conn = null;
let ch = null;
let rl = null;
let shuttingDown = false;
let me = username; // replaced by the name as registered (e.g. "alice" -> "Alice")
let service = null;   // request/reply client for the chat service
let sessionId = null; // this login, for the online list
let heartbeatTimer = null;

// Leave the room cleanly: stop reading input, close the channel, then close the
// connection. Closing the connection properly tells RabbitMQ the client left on
// purpose, so the broker no longer logs "client unexpectedly closed TCP connection".
async function shutdown(reason, exitCode = 0) {
  if (shuttingDown) return; // several events can fire at once (e.g. Ctrl+C closes stdin too)
  shuttingDown = true;

  if (rl) rl.close();
  if (heartbeatTimer) clearInterval(heartbeatTimer);
  // Tell the chat service we left, so we drop off the online list straight away
  if (service && sessionId) await service.leaveRoom(sessionId);
  try { if (ch) await ch.close(); } catch { /* already closed */ }
  try { if (conn) await conn.close(); } catch { /* already closed */ }

  if (reason) console.log(`\nLeft "${room}" (${reason}).`);
  process.exit(exitCode);
}

// Ctrl+C, a kill command, or closing the terminal window (SIGHUP, also on Windows)
process.on('SIGINT', () => shutdown('Ctrl+C'));
process.on('SIGTERM', () => shutdown('terminated'));
process.on('SIGHUP', () => shutdown('terminal closed'));

// Ask for the password without showing it on screen. The CHAT_PASSWORD
// environment variable skips the prompt (used by the automated tests).
function askPassword() {
  if (process.env.CHAT_PASSWORD !== undefined) return Promise.resolve(process.env.CHAT_PASSWORD);
  return new Promise((resolve) => {
    const isTerminal = Boolean(process.stdin.isTTY);
    const prompt = readline.createInterface({ input: process.stdin, output: process.stdout, terminal: isTerminal });
    let hide = false;
    prompt._writeToOutput = (text) => { if (!hide) process.stdout.write(text); }; // hide typed characters
    let answered = false;
    prompt.on('SIGINT', () => { prompt.close(); shutdown('Ctrl+C'); });
    prompt.on('close', () => { if (!answered) shutdown('no password entered', 1); }); // input ended
    prompt.question(`Password for ${username}: `, (answer) => {
      answered = true;
      prompt.close();
      if (isTerminal) process.stdout.write('\n');
      resolve(answer);
    });
    hide = isTerminal;
  });
}

const shown = new Set(); // ids of messages already printed, so none is printed twice

// ---------- Online list ----------
let online = []; // names currently in the room

function printOnline() {
  console.log(`Online now (${online.length}): ${online.join(', ')}`);
}

// A new online list arrived: print who joined and who left since the last one
function updateOnline(users) {
  const joined = users.filter((u) => !online.includes(u));
  const left = online.filter((u) => !users.includes(u));
  online = users;
  joined.filter((u) => u !== me).forEach((u) => console.log(`\n* ${u} joined the room`));
  left.filter((u) => u !== me).forEach((u) => console.log(`\n* ${u} left the room`));
}

function show(m, fromHistory = false) {
  if (m.id) {
    if (shown.has(m.id)) return;
    shown.add(m.id);
  }
  if (m.user === me && !fromHistory) return; // own live messages are not echoed back
  const name = m.user === me ? `${m.user} (you)` : m.user;
  console.log(fromHistory ? `[${name}]: ${m.text}` : `\n[${name}]: ${m.text}`);
}

async function main() {
  const password = await askPassword();

  conn = await amqp.connect(`amqp://localhost:${port}`);

  // If RabbitMQ itself goes away, say so instead of crashing with a stack trace
  conn.on('error', () => { /* the 'close' handler below reports it */ });
  conn.on('close', () => {
    if (shuttingDown) return;
    conn = null;
    ch = null;
    shutdown('lost connection to RabbitMQ', 1);
  });

  // Log in through the chat service before joining
  service = await createServiceClient(conn);
  const result = await service.login(username, password);
  if (result === null) {
    console.log('Could not log in: the chat service is not running (start it with: npm.cmd run service).');
    await service.close();
    return shutdown(null, 1);
  }
  if (!result.ok) {
    console.log(`Could not log in: ${result.error}`);
    await service.close();
    return shutdown(null, 1);
  }
  me = result.user;
  sessionId = result.sessionId;
  console.log(result.created ? `New account created for ${me}.` : `Logged in as ${me}.`);

  // "Still here" signal, so the service knows we have not crashed
  heartbeatTimer = setInterval(() => service.heartbeat(sessionId, me, room), HEARTBEAT_MS);

  ch = await conn.createChannel();
  const queue = await setUpRoom(ch, room);

  // Start listening before asking for history, so nothing sent in between is missed.
  // Live messages are held back until the history has been printed, to keep the order.
  let held = [];
  const handle = (data) => (data.roster ? updateOnline(data.roster) : show(data));
  await ch.consume(queue, (msg) => {
    if (!msg) return shutdown('room closed by the server', 1); // consumer cancelled by broker
    let data;
    try { data = JSON.parse(msg.content.toString()); } catch { return; } // ignore malformed messages
    if (msg.fields.exchange === ROSTER_EXCHANGE) {
      if (!Array.isArray(data.users)) return;
      data = { roster: data.users };
    }
    if (held) held.push(data); else handle(data);
  }, { noAck: true });

  // Appear on the room's online list (and get the current list back)
  const joined = await service.joinRoom(sessionId, room);
  if (joined && joined.ok) online = joined.users;

  console.log(`Joined "${room}" as ${me}. Type a message and press Enter (/who = who is online, /quit = leave).`);

  // Earlier messages from the chat service
  const earlier = await service.fetchHistory(room);
  if (earlier === null) {
    console.log('(Message history unavailable: is the chat service running?)');
  } else if (earlier.length === 0) {
    console.log('(No earlier messages in this room.)');
  } else {
    console.log(`--- last ${earlier.length} message(s) ---`);
    earlier.forEach((m) => show(m, true));
    console.log('--- end of history ---');
  }
  if (joined && joined.ok) printOnline();
  const waiting = held;
  held = null;
  waiting.forEach(handle);

  // Send what the user types
  rl = readline.createInterface({ input: process.stdin });
  rl.on('line', (line) => {
    if (!line.trim()) return;
    if (line.trim() === '/quit') return shutdown('/quit');
    if (line.trim() === '/who') return printOnline();
    const message = makeMessage(me, line);
    shown.add(message.id);
    publishMessage(ch, room, message);
  });
  // Input ended (Ctrl+D / Ctrl+Z then Enter, or the input pipe closed)
  rl.on('close', () => shutdown('input closed'));
}

main().catch((err) => {
  console.error('Could not connect to RabbitMQ:', err.message);
  process.exit(1);
});
