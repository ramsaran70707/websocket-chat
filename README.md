# WebSocket Chat

A real-time, multi-room chat application whose **WebSocket server is implemented from scratch** on top of Node's `http` module, following [RFC 6455](https://datatracker.ietf.org/doc/html/rfc6455). There are **zero dependencies**: no `ws`, no `socket.io`.

![Chat screenshot](docs/screenshot.png)

## Features

**WebSocket protocol layer** (`src/websocket.js`)
- Opening handshake: computes `Sec-WebSocket-Accept` and validates the key, version and path, answering 400, 404 or 426 when they're wrong
- An **incremental frame parser** that handles frames split across TCP packets, 7/16/64-bit payload lengths and client masking
- **Fragmented messages**, including control frames interleaved between fragments
- Ping/pong, a **heartbeat** that disconnects dead clients, and the full close handshake with status codes
- Security limits: maximum payload size (`1009`), rejection of unmasked client frames (`1002`), and **UTF-8 validation** of text frames (`1007`)

**Chat application** (`src/chat.js`)
- Nicknames (unique, case-insensitive), rooms that are created on demand and removed when empty, and switching between rooms
- **Message history** (last 50 per room) delivered when you join
- Presence lists, a typing indicator, renaming, and join/leave notices
- A per-connection **token-bucket rate limiter**, with input validation and length limits

**Web client** (`public/index.html`)
- A single file with no framework or build step, served by the same server
- **Automatic reconnection with exponential backoff**, rejoining your room afterwards
- All user content is rendered with `textContent`, so a message can't inject HTML

## Run it

```bash
npm start            # http://localhost:8080
```

Open it in two browser windows and chat with yourself. Set `PORT` to use another port.

## Wire protocol

Every message is a JSON object with a `type`:

| Direction | Types |
|---|---|
| client → server | `join {name, room}`, `message {text}`, `typing`, `switch {room}`, `rename {name}` |
| server → client | `welcome {id, name, room, rooms, users, history}`, `message {from, text, ts}`, `system {text}`, `presence {users}`, `rooms {rooms}`, `typing {name}`, `error {error}` |

## Tests

```bash
npm test
```

No test libraries are needed (`node:test`). The tests use two independent clients:

1. **Node's built-in `WebSocket`** (a separate, spec-compliant implementation) to prove interoperability.
2. **A raw TCP client** that hand-crafts frames to test edge cases a normal client never sends: fragmented messages with a ping in the middle, unmasked frames, invalid UTF-8, oversized payloads, orphan continuation frames, reserved opcodes, bad handshakes, and a dead peer that stops answering pings.

They also check the accept key against the RFC's own example, frame round-trips at every length boundary (0, 125, 126, 65535, 65536 and 200 KB), and end-to-end chat flows: presence, history, room isolation, typing, validation, rate limiting, and static file serving with path-traversal protection.

## Project layout

```
src/
├── websocket.js   # RFC 6455: handshake, frame parser and encoder, connections, heartbeat
├── chat.js        # rooms, history, presence, rate limiting
└── server.js      # HTTP static server + wiring
public/index.html  # browser client
test/              # protocol and chat tests
```

## License

MIT
