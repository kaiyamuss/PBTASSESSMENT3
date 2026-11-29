# PBT205 Chat Application (RabbitMQ)

A multi-room chat app built on RabbitMQ, with a command-line client and a web page. This is the Assessment 3 extension of the Assessment 1 chat prototype.

## Features
- Chat rooms: messages stay in their own room, and the command line and browser can chat with each other
- Message history: anyone joining sees the room's last 50 messages, saved in SQLite through a durable queue
- Login: passwords stored as salted scrypt hashes, usernames unique regardless of capitals, lockout after 5 wrong passwords
- Online list: shows who's in each room, crashed clients drop off within 15 seconds, one login per account
- Clean shutdown: no "unexpectedly closed TCP connection" warnings in the RabbitMQ log
- 34 automated tests

## Requirements
- Node.js 22.13 or newer
- Docker Desktop (for RabbitMQ)

## Setup (once)
```
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
npm install
```
(On Windows PowerShell, use `npm.cmd` instead of `npm`.)

## Running (each in its own terminal, inside this folder)
1. Start the RabbitMQ container in Docker Desktop.
2. Chat service (history, logins, online list): `npm run service`
3. Command-line client: `node chat.js <username> [port] [room]`, for example `node chat.js Alice 5672 sports`
   - The first login with a new name creates the account. The password is hidden as you type.
   - `/who` shows who's online, and `/quit` leaves.
4. Web version: `node server.js`, then open http://localhost:3000

## Tests
```
npm test
```
Expect 34 tests. On Windows, 33 pass and 1 is skipped, because Windows can't send Ctrl+C to a test process. The tests use their own temporary database and RabbitMQ names, so they never touch real data.

## Files
| File | What it is |
|---|---|
| `chat.js` | Command-line client |
| `server.js` | Web bridge between the browser (WebSocket) and RabbitMQ |
| `public/index.html` | The web page |
| `service.js` | Chat service: the only program that touches the database |
| `lib/common.js` | Code shared by the client and the web bridge |
| `test/chat.test.js` | Automated tests |

The RabbitMQ management dashboard is at http://localhost:15672 (user `guest`, password `guest`).
