'use strict';

/**
 * Chat application protocol on top of WebSockets. Messages are JSON objects:
 *
 *   client -> server: {type:"join", name, room} | {type:"message", text} | {type:"typing"}
 *                     {type:"switch", room} | {type:"rename", name}
 *   server -> client: {type:"welcome", id, name, room, rooms, users, history}
 *                     {type:"message", id, from, text, ts} | {type:"system", text, ts}
 *                     {type:"presence", room, users} | {type:"typing", name}
 *                     {type:"rooms", rooms} | {type:"error", error}
 */

const HISTORY = 50;
const MAX_TEXT = 2000;
const NAME_RE = /^[\p{L}\p{N}_ .-]{1,24}$/u;
const ROOM_RE = /^[a-z0-9-]{1,32}$/;

class ChatServer {
  constructor(wss, { now = Date.now, rateLimit = { capacity: 10, perSecond: 2 } } = {}) {
    this.wss = wss;
    this.now = now;
    this.rateLimit = rateLimit;
    this.rooms = new Map(); // name -> { members: Set<client>, history: [] }
    this.nextId = 1;
    this.room('general');
    wss.on('connection', (ws) => this._onConnection(ws));
  }

  room(name) {
    if (!this.rooms.has(name)) this.rooms.set(name, { members: new Set(), history: [] });
    return this.rooms.get(name);
  }

  _onConnection(ws) {
    const client = { ws, id: null, name: null, room: null, tokens: this.rateLimit.capacity, last: this.now() };
    ws.on('message', (data, isBinary) => {
      if (isBinary) return this._send(client, { type: 'error', error: 'binary messages are not supported' });
      let msg;
      try {
        msg = JSON.parse(data);
      } catch {
        return this._send(client, { type: 'error', error: 'invalid JSON' });
      }
      if (!this._allow(client)) return this._send(client, { type: 'error', error: 'slow down' });
      this._handle(client, msg);
    });
    ws.on('close', () => this._leave(client, 'left'));
  }

  /** Token bucket per connection. */
  _allow(client) {
    const t = this.now();
    const { capacity, perSecond } = this.rateLimit;
    client.tokens = Math.min(capacity, client.tokens + ((t - client.last) / 1000) * perSecond);
    client.last = t;
    if (client.tokens < 1) return false;
    client.tokens -= 1;
    return true;
  }

  _handle(client, msg) {
    if (!msg || typeof msg.type !== 'string') return this._send(client, { type: 'error', error: 'missing type' });
    if (msg.type !== 'join' && !client.name) return this._send(client, { type: 'error', error: 'join first' });
    switch (msg.type) {
      case 'join': {
        if (client.name) return this._send(client, { type: 'error', error: 'already joined' });
        const name = String(msg.name || '').trim();
        const room = String(msg.room || 'general').toLowerCase();
        if (!NAME_RE.test(name)) return this._send(client, { type: 'error', error: 'invalid name' });
        if (!ROOM_RE.test(room)) return this._send(client, { type: 'error', error: 'invalid room' });
        if (this._nameTaken(name)) return this._send(client, { type: 'error', error: 'name taken' });
        client.id = this.nextId++;
        client.name = name;
        this._enter(client, room);
        return undefined;
      }
      case 'message': {
        const text = String(msg.text || '').trim();
        if (!text) return undefined;
        if (text.length > MAX_TEXT) return this._send(client, { type: 'error', error: 'message too long' });
        const out = { type: 'message', id: client.id, from: client.name, text, ts: this.now() };
        this._record(client.room, out);
        return this._broadcast(client.room, out);
      }
      case 'typing':
        return this._broadcast(client.room, { type: 'typing', name: client.name }, client);
      case 'switch': {
        const room = String(msg.room || '').toLowerCase();
        if (!ROOM_RE.test(room)) return this._send(client, { type: 'error', error: 'invalid room' });
        if (room === client.room) return undefined;
        this._leave(client, `moved to #${room}`);
        this._enter(client, room);
        return undefined;
      }
      case 'rename': {
        const name = String(msg.name || '').trim();
        if (!NAME_RE.test(name)) return this._send(client, { type: 'error', error: 'invalid name' });
        if (this._nameTaken(name)) return this._send(client, { type: 'error', error: 'name taken' });
        const old = client.name;
        client.name = name;
        this._system(client.room, `${old} is now known as ${name}`);
        return this._presence(client.room);
      }
      default:
        return this._send(client, { type: 'error', error: `unknown type ${msg.type}` });
    }
  }

  _nameTaken(name) {
    const lower = name.toLowerCase();
    for (const r of this.rooms.values()) {
      for (const c of r.members) if (c.name.toLowerCase() === lower) return true;
    }
    return false;
  }

  _enter(client, roomName) {
    const r = this.room(roomName);
    client.room = roomName;
    r.members.add(client);
    this._send(client, {
      type: 'welcome', id: client.id, name: client.name, room: roomName,
      rooms: this._roomList(), users: this._users(roomName), history: r.history,
    });
    this._system(roomName, `${client.name} joined`, client);
    this._presence(roomName);
    this._broadcastAll({ type: 'rooms', rooms: this._roomList() });
  }

  _leave(client, verb) {
    if (!client.room) return;
    const roomName = client.room;
    const r = this.rooms.get(roomName);
    r.members.delete(client);
    client.room = null;
    this._system(roomName, `${client.name} ${verb}`);
    this._presence(roomName);
    if (r.members.size === 0 && roomName !== 'general') this.rooms.delete(roomName); // empty rooms disappear
    this._broadcastAll({ type: 'rooms', rooms: this._roomList() });
  }

  _record(roomName, msg) {
    const h = this.room(roomName).history;
    h.push(msg);
    if (h.length > HISTORY) h.shift();
  }

  _system(roomName, text, except) {
    const msg = { type: 'system', text, ts: this.now() };
    this._record(roomName, msg);
    this._broadcast(roomName, msg, except);
  }

  _presence(roomName) {
    this._broadcast(roomName, { type: 'presence', room: roomName, users: this._users(roomName) });
  }

  _users(roomName) {
    const r = this.rooms.get(roomName);
    return r ? [...r.members].map((c) => c.name).sort() : [];
  }

  _roomList() {
    return [...this.rooms.entries()]
      .map(([name, r]) => ({ name, users: r.members.size }))
      .sort((a, b) => a.name.localeCompare(b.name));
  }

  _send(client, obj) {
    client.ws.send(JSON.stringify(obj));
  }

  _broadcast(roomName, obj, except) {
    const r = this.rooms.get(roomName);
    if (!r) return;
    const data = JSON.stringify(obj);
    for (const c of r.members) if (c !== except) c.ws.send(data);
  }

  _broadcastAll(obj) {
    const data = JSON.stringify(obj);
    for (const r of this.rooms.values()) for (const c of r.members) c.ws.send(data);
  }
}

module.exports = { ChatServer, HISTORY, MAX_TEXT };
