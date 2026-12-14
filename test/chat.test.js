'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createServer } = require('../src/server');

async function start(t, chatOptions) {
  const app = createServer({ chat: chatOptions });
  await new Promise((r) => app.server.listen(0, '127.0.0.1', r));
  const url = `ws://127.0.0.1:${app.server.address().port}/ws`;
  let stopped = false;
  const handle = {
    ...app,
    url,
    stop() {
      if (stopped) return;
      stopped = true;
      app.wss.close();
      for (const ws of app.wss.clients) ws.terminate();
      app.server.closeAllConnections();
      app.server.close();
    },
  };
  t.after(() => handle.stop()); // clean up even when an assertion fails
  return handle;
}

/** A test user built on Node's built-in WebSocket client. */
async function user(url, name, room) {
  const ws = new WebSocket(url);
  const inbox = [];
  let wake = null;
  ws.onmessage = (e) => {
    inbox.push(JSON.parse(e.data));
    if (wake) wake();
  };
  await new Promise((r) => { ws.onopen = r; });
  const u = {
    ws,
    send: (obj) => ws.send(JSON.stringify(obj)),
    /** Wait for the next message matching `pred` (skipping others). */
    async waitFor(pred, ms = 1000) {
      const deadline = Date.now() + ms;
      for (;;) {
        const i = inbox.findIndex(pred);
        if (i >= 0) return inbox.splice(i, 1)[0];
        if (Date.now() > deadline) throw new Error(`timed out; inbox: ${JSON.stringify(inbox)}`);
        await new Promise((r) => { wake = r; setTimeout(r, 20); });
      }
    },
    close: () => ws.close(),
  };
  if (name) {
    u.send({ type: 'join', name, room });
    u.welcome = await u.waitFor((m) => m.type === 'welcome' || m.type === 'error');
  }
  return u;
}

test('users join, chat, and see presence', async (t) => {
  const app = await start(t);
  const ada = await user(app.url, 'Ada');
  assert.equal(ada.welcome.type, 'welcome');
  assert.deepEqual(ada.welcome.users, ['Ada']);

  const bob = await user(app.url, 'Bob');
  const presence = await ada.waitFor((m) => m.type === 'presence' && m.users.length === 2);
  assert.deepEqual(presence.users, ['Ada', 'Bob']);
  assert.equal((await ada.waitFor((m) => m.type === 'system')).text, 'Bob joined');

  bob.send({ type: 'message', text: 'hi Ada' });
  const msg = await ada.waitFor((m) => m.type === 'message');
  assert.equal(msg.from, 'Bob');
  assert.equal(msg.text, 'hi Ada');
  await bob.waitFor((m) => m.type === 'message'); // sender gets their own message too

  bob.close();
  assert.equal((await ada.waitFor((m) => m.type === 'system' && m.text.includes('left'))).text, 'Bob left');
  ada.close();
  app.stop();
});

test('new members receive room history', async (t) => {
  const app = await start(t);
  const a = await user(app.url, 'Ann');
  a.send({ type: 'message', text: 'first!' });
  await a.waitFor((m) => m.type === 'message');
  const b = await user(app.url, 'Ben');
  const texts = b.welcome.history.filter((m) => m.type === 'message').map((m) => m.text);
  assert.deepEqual(texts, ['first!']);
  a.close(); b.close();
  app.stop();
});

test('rooms are isolated and switching updates both rooms', async (t) => {
  const app = await start(t);
  const a = await user(app.url, 'Ann');
  const b = await user(app.url, 'Ben', 'random');
  assert.equal(b.welcome.room, 'random');
  a.send({ type: 'message', text: 'only in general' });
  await a.waitFor((m) => m.type === 'message');
  await assert.rejects(b.waitFor((m) => m.type === 'message', 150));

  b.send({ type: 'switch', room: 'general' });
  const w = await b.waitFor((m) => m.type === 'welcome');
  assert.equal(w.room, 'general');
  assert.deepEqual(w.users, ['Ann', 'Ben']);
  const rooms = await a.waitFor((m) => m.type === 'rooms' && m.rooms.length === 1 && m.rooms[0].users === 2);
  assert.deepEqual(rooms.rooms, [{ name: 'general', users: 2 }]); // empty room removed
  a.close(); b.close();
  app.stop();
});

test('typing indicators go to others only', async (t) => {
  const app = await start(t);
  const a = await user(app.url, 'Ann');
  const b = await user(app.url, 'Ben');
  b.send({ type: 'typing' });
  assert.equal((await a.waitFor((m) => m.type === 'typing')).name, 'Ben');
  await assert.rejects(b.waitFor((m) => m.type === 'typing', 150));
  a.close(); b.close();
  app.stop();
});

test('validation: names, duplicates, join-first, long messages, bad JSON', async (t) => {
  const app = await start(t);
  const a = await user(app.url, 'Ann');
  assert.equal((await user(app.url, 'ann')).welcome.error, 'name taken');   // case-insensitive
  assert.equal((await user(app.url, '<script>')).welcome.error, 'invalid name');
  assert.equal((await user(app.url, 'Zed', 'Bad Room!')).welcome.error, 'invalid room');

  const anon = await user(app.url);
  anon.send({ type: 'message', text: 'hello?' });
  assert.equal((await anon.waitFor((m) => m.type === 'error')).error, 'join first');
  anon.ws.send('{not json');
  assert.equal((await anon.waitFor((m) => m.type === 'error')).error, 'invalid JSON');

  a.send({ type: 'message', text: 'x'.repeat(2001) });
  assert.equal((await a.waitFor((m) => m.type === 'error')).error, 'message too long');
  a.send({ type: 'rename', name: 'Annie' });
  assert.equal((await a.waitFor((m) => m.type === 'system')).text, 'Ann is now known as Annie');
  a.close(); anon.close();
  app.stop();
});

test('rate limiting per connection', async (t) => {
  let now = 0;
  const app = await start(t, { now: () => now, rateLimit: { capacity: 3, perSecond: 1 } });
  const a = await user(app.url, 'Ann');          // join used 1 token
  a.send({ type: 'message', text: '1' });
  a.send({ type: 'message', text: '2' });
  a.send({ type: 'message', text: '3' });        // over the limit
  assert.equal((await a.waitFor((m) => m.type === 'error')).error, 'slow down');
  now += 1000;                                   // one token refills
  a.send({ type: 'message', text: 'later' });
  assert.equal((await a.waitFor((m) => m.type === 'message' && m.text === 'later')).text, 'later');
  a.close();
  app.stop();
});

test('serves the web client and health endpoint', async (t) => {
  const app = await start(t);
  const base = app.url.replace('ws://', 'http://').replace('/ws', '');
  const html = await (await fetch(base + '/')).text();
  assert.match(html, /<title>Chat<\/title>/);
  assert.equal((await fetch(base + '/health')).status, 200);
  assert.equal((await fetch(base + '/../package.json')).status, 404);
  app.stop();
});
