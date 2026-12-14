'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const http = require('node:http');
const crypto = require('node:crypto');
const {
  WebSocketServer, FrameParser, acceptKey, encodeFrame, encodeMaskedFrame, OP,
} = require('../src/websocket');

async function startEcho(opts = {}) {
  const server = http.createServer();
  const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 1024, ...opts });
  wss.on('connection', (ws) => ws.on('message', (data, binary) => ws.send(binary ? data : `echo:${data}`)));
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { server, wss, port: server.address().port };
}

/** Raw TCP client: performs the handshake by hand, then exchanges frames. */
async function rawClient(port) {
  const sock = net.connect(port, '127.0.0.1');
  await new Promise((r) => sock.once('connect', r));
  const key = crypto.randomBytes(16).toString('base64');
  sock.write(`GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n`
    + `Sec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
  let buf = Buffer.alloc(0);
  const frames = [];
  let waiters = [];
  let headerDone = false;
  const parser = new FrameParser({ maxPayload: 1 << 20, requireMask: false, onFrame: (f) => {
    frames.push(f);
    waiters.forEach((w) => w());
    waiters = [];
  } });
  sock.on('data', (chunk) => {
    if (!headerDone) {
      buf = Buffer.concat([buf, chunk]);
      const i = buf.indexOf('\r\n\r\n');
      if (i < 0) return;
      const head = buf.subarray(0, i).toString();
      assert.match(head, /^HTTP\/1.1 101/);
      assert.ok(head.includes(`Sec-WebSocket-Accept: ${acceptKey(key)}`));
      headerDone = true;
      chunk = buf.subarray(i + 4);
    }
    if (chunk.length) parser.push(chunk);
  });
  const closed = new Promise((r) => sock.once('close', r));
  return {
    sock,
    closed,
    send: (b) => sock.write(b),
    async next() {
      while (!frames.length) await new Promise((r) => waiters.push(r));
      return frames.shift();
    },
  };
}

test('accept key matches the RFC 6455 example', () => {
  assert.equal(acceptKey('dGhlIHNhbXBsZSBub25jZQ=='), 's3pPLMBiTxaQ9kYGzzhZRbK+xOo=');
});

test('frame encoding covers 7, 16 and 64-bit lengths and round-trips through the parser', () => {
  for (const size of [0, 125, 126, 65535, 65536, 200000]) {
    const payload = crypto.randomBytes(size);
    const got = [];
    const p = new FrameParser({ maxPayload: 1 << 20, requireMask: true, onFrame: (f) => got.push(f) });
    const frame = encodeMaskedFrame(OP.BINARY, payload);
    for (let i = 0; i < frame.length; i += 7000) p.push(frame.subarray(i, i + 7000)); // split delivery
    assert.equal(got.length, 1);
    assert.ok(got[0].payload.equals(payload), `size ${size}`);
  }
});

test('interoperates with an independent client (Node\'s built-in WebSocket)', async () => {
  const { server, wss, port } = await startEcho();
  const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
  await new Promise((r) => { ws.onopen = r; });
  const replies = [];
  ws.onmessage = (e) => replies.push(e.data);
  ws.send('hello');
  ws.send('ünïcødé ✓');
  while (replies.length < 2) await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(replies, ['echo:hello', 'echo:ünïcødé ✓']);
  const closed = new Promise((r) => { ws.onclose = (e) => r(e.code); });
  ws.close(1000, 'bye');
  assert.equal(await closed, 1000);
  wss.close();
  server.close();
});

test('reassembles fragmented messages with a ping in the middle', async () => {
  const { server, wss, port } = await startEcho();
  const c = await rawClient(port);
  c.send(encodeMaskedFrame(OP.TEXT, 'Hel', false));
  c.send(encodeMaskedFrame(OP.PING, 'beat'));               // control frames may interleave
  c.send(encodeMaskedFrame(OP.CONT, 'lo, ', false));
  c.send(encodeMaskedFrame(OP.CONT, 'world'));
  const pong = await c.next();
  assert.equal(pong.opcode, OP.PONG);
  assert.equal(pong.payload.toString(), 'beat');
  const msg = await c.next();
  assert.equal(msg.payload.toString(), 'echo:Hello, world');
  c.sock.destroy();
  wss.close();
  server.close();
});

async function expectClose(port, frames, code) {
  const c = await rawClient(port);
  frames.forEach((f) => c.send(f));
  const f = await c.next();
  assert.equal(f.opcode, OP.CLOSE);
  assert.equal(f.payload.readUInt16BE(0), code);
  await c.closed;
}

test('protocol violations close with the right status code', async () => {
  const { server, wss, port } = await startEcho();
  await expectClose(port, [encodeFrame(OP.TEXT, 'not masked')], 1002);
  await expectClose(port, [encodeMaskedFrame(OP.TEXT, Buffer.from([0xff, 0xfe]))], 1007);   // bad UTF-8
  await expectClose(port, [encodeMaskedFrame(OP.TEXT, 'x'.repeat(2000))], 1009);            // > maxPayload
  await expectClose(port, [encodeMaskedFrame(OP.CONT, 'orphan')], 1002);
  await expectClose(port, [encodeMaskedFrame(0x3, 'reserved opcode')], 1002);
  wss.close();
  server.close();
});

test('echoes the close handshake', async () => {
  const { server, wss, port } = await startEcho();
  const c = await rawClient(port);
  const payload = Buffer.alloc(2);
  payload.writeUInt16BE(1000);
  c.send(encodeMaskedFrame(OP.CLOSE, payload));
  const f = await c.next();
  assert.equal(f.opcode, OP.CLOSE);
  assert.equal(f.payload.readUInt16BE(0), 1000);
  await c.closed;
  assert.equal(wss.clients.size, 0);
  wss.close();
  server.close();
});

test('rejects bad handshakes', async () => {
  const { server, wss, port } = await startEcho();
  const status = (headers, path = '/ws') => new Promise((resolve) => {
    const req = http.request({ port, path, headers: { Connection: 'Upgrade', Upgrade: 'websocket', ...headers } });
    req.on('response', (res) => resolve(res.statusCode));
    req.on('error', () => resolve('error'));
    req.end();
  });
  const key = crypto.randomBytes(16).toString('base64');
  assert.equal(await status({ 'Sec-WebSocket-Version': '13' }), 400);                       // no key
  assert.equal(await status({ 'Sec-WebSocket-Key': key, 'Sec-WebSocket-Version': '8' }), 426);
  assert.equal(await status({ 'Sec-WebSocket-Key': key, 'Sec-WebSocket-Version': '13' }, '/other'), 404);
  wss.close();
  server.close();
});

test('heartbeat drops clients that stop answering pings', async () => {
  const { server, wss, port } = await startEcho({ heartbeatMs: 50 });
  const c = await rawClient(port);
  c.sock.pause(); // simulate a dead peer: never read pings, never pong
  await new Promise((r) => setTimeout(r, 200));
  assert.equal(wss.clients.size, 0);
  c.sock.destroy();
  wss.close();
  server.close();
});
