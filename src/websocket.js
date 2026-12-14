'use strict';

/**
 * A WebSocket server implementation (RFC 6455) on top of node:http, with no dependencies.
 *
 *  - Opening handshake: Sec-WebSocket-Accept = base64(sha1(key + GUID))
 *  - Frame parser: FIN/opcode, client masking, 7/16/64-bit payload lengths,
 *    fragmented messages, interleaved control frames, payload size limits
 *  - Control frames: ping/pong, close with status codes and reasons
 *  - UTF-8 validation of text frames (close code 1007 on invalid data)
 */

const crypto = require('node:crypto');
const { EventEmitter } = require('node:events');

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const OP = { CONT: 0x0, TEXT: 0x1, BINARY: 0x2, CLOSE: 0x8, PING: 0x9, PONG: 0xA };
const CLOSE = { NORMAL: 1000, GOING_AWAY: 1001, PROTOCOL: 1002, INVALID_DATA: 1007, TOO_BIG: 1009 };

function acceptKey(key) {
  return crypto.createHash('sha1').update(key + GUID).digest('base64');
}

/** Encodes one unmasked server-to-client frame. */
function encodeFrame(opcode, payload, fin = true) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
  const len = data.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  header[0] = (fin ? 0x80 : 0) | opcode;
  return Buffer.concat([header, data]);
}

/** Masks a payload (used by the test client; servers must not mask). */
function encodeMaskedFrame(opcode, payload, fin = true) {
  const frame = encodeFrame(opcode, payload, fin);
  const headerLen = frame[1] === 126 ? 4 : frame[1] === 127 ? 10 : 2;
  const mask = crypto.randomBytes(4);
  const header = Buffer.from(frame.subarray(0, headerLen));
  header[1] |= 0x80;
  const body = Buffer.from(frame.subarray(headerLen));
  for (let i = 0; i < body.length; i++) body[i] ^= mask[i & 3];
  return Buffer.concat([header, mask, body]);
}

class ProtocolError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

/**
 * Incremental frame parser. Feed it bytes; it calls onFrame({fin, opcode, payload})
 * for each complete frame. Requires masking (client-to-server) when `requireMask` is set.
 */
class FrameParser {
  constructor({ maxPayload, requireMask, onFrame }) {
    this.buf = Buffer.alloc(0);
    this.maxPayload = maxPayload;
    this.requireMask = requireMask;
    this.onFrame = onFrame;
  }

  push(chunk) {
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    for (;;) {
      const frame = this._next();
      if (!frame) return;
      this.onFrame(frame);
    }
  }

  _next() {
    const b = this.buf;
    if (b.length < 2) return null;
    const fin = (b[0] & 0x80) !== 0;
    if (b[0] & 0x70) throw new ProtocolError(CLOSE.PROTOCOL, 'reserved bits set');
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let offset = 2;

    if (![0, 1, 2, 8, 9, 10].includes(opcode)) throw new ProtocolError(CLOSE.PROTOCOL, `unknown opcode ${opcode}`);
    const control = opcode >= 0x8;
    if (control && (!fin || len > 125)) throw new ProtocolError(CLOSE.PROTOCOL, 'invalid control frame');
    if (this.requireMask && !masked) throw new ProtocolError(CLOSE.PROTOCOL, 'client frames must be masked');

    if (len === 126) {
      if (b.length < 4) return null;
      len = b.readUInt16BE(2);
      offset = 4;
    } else if (len === 127) {
      if (b.length < 10) return null;
      const big = b.readBigUInt64BE(2);
      if (big > BigInt(this.maxPayload)) throw new ProtocolError(CLOSE.TOO_BIG, 'frame too large');
      len = Number(big);
      offset = 10;
    }
    if (len > this.maxPayload) throw new ProtocolError(CLOSE.TOO_BIG, 'frame too large');

    const maskLen = masked ? 4 : 0;
    if (b.length < offset + maskLen + len) return null;
    let payload = b.subarray(offset + maskLen, offset + maskLen + len);
    if (masked) {
      const mask = b.subarray(offset, offset + 4);
      payload = Buffer.from(payload);
      for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    }
    this.buf = b.subarray(offset + maskLen + len);
    return { fin, opcode, payload };
  }
}

const utf8 = new TextDecoder('utf-8', { fatal: true });

/** One accepted WebSocket connection. Events: 'message', 'close', 'pong', 'error'. */
class WebSocketConnection extends EventEmitter {
  constructor(socket, { maxPayload = 1 << 20, requireMask = true } = {}) {
    super();
    this.socket = socket;
    this.readyState = 'open';
    this.isAlive = true;
    this.maxPayload = maxPayload;
    this._fragments = null; // { opcode, chunks, size }

    this.parser = new FrameParser({ maxPayload, requireMask, onFrame: (f) => this._onFrame(f) });
    socket.on('data', (chunk) => this._receive(chunk));
    socket.on('close', () => this._finish(1006, 'connection lost'));
    socket.on('error', (err) => this.emit('error', err));
  }

  _receive(chunk) {
    if (this.readyState === 'closed') return;
    try {
      this.parser.push(chunk);
    } catch (err) {
      this._fail(err.code || CLOSE.PROTOCOL, err.message);
    }
  }

  _onFrame({ fin, opcode, payload }) {
    switch (opcode) {
      case OP.PING:
        this._write(encodeFrame(OP.PONG, payload));
        return;
      case OP.PONG:
        this.isAlive = true;
        this.emit('pong', payload);
        return;
      case OP.CLOSE: {
        let code = 1005;
        let reason = '';
        if (payload.length === 1) return this._fail(CLOSE.PROTOCOL, 'bad close payload');
        if (payload.length >= 2) {
          code = payload.readUInt16BE(0);
          try {
            reason = utf8.decode(payload.subarray(2));
          } catch {
            return this._fail(CLOSE.INVALID_DATA, 'invalid UTF-8 in close reason');
          }
        }
        if (this.readyState === 'open') {
          this._write(encodeFrame(OP.CLOSE, payload.subarray(0, 2)));
        }
        this.readyState = 'closing';
        this.socket.end();
        this._finish(code, reason);
        return;
      }
      case OP.TEXT:
      case OP.BINARY:
        if (this._fragments) return this._fail(CLOSE.PROTOCOL, 'expected continuation frame');
        if (fin) return this._deliver(opcode, payload);
        this._fragments = { opcode, chunks: [payload], size: payload.length };
        return;
      case OP.CONT: {
        if (!this._fragments) return this._fail(CLOSE.PROTOCOL, 'unexpected continuation frame');
        const f = this._fragments;
        f.chunks.push(payload);
        f.size += payload.length;
        if (f.size > this.maxPayload) return this._fail(CLOSE.TOO_BIG, 'message too large');
        if (fin) {
          this._fragments = null;
          this._deliver(f.opcode, Buffer.concat(f.chunks));
        }
        return;
      }
      default:
        this._fail(CLOSE.PROTOCOL, 'bad opcode');
    }
  }

  _deliver(opcode, data) {
    if (opcode === OP.TEXT) {
      let text;
      try {
        text = utf8.decode(data);
      } catch {
        return this._fail(CLOSE.INVALID_DATA, 'invalid UTF-8');
      }
      this.emit('message', text, false);
    } else {
      this.emit('message', data, true);
    }
  }

  _write(buf) {
    if (!this.socket.destroyed) this.socket.write(buf);
  }

  send(data) {
    if (this.readyState !== 'open') return false;
    const binary = Buffer.isBuffer(data);
    this._write(encodeFrame(binary ? OP.BINARY : OP.TEXT, binary ? data : String(data)));
    return true;
  }

  ping(data = '') {
    if (this.readyState === 'open') this._write(encodeFrame(OP.PING, data));
  }

  close(code = CLOSE.NORMAL, reason = '') {
    if (this.readyState !== 'open') return;
    this.readyState = 'closing';
    const r = Buffer.from(reason);
    const payload = Buffer.alloc(2 + r.length);
    payload.writeUInt16BE(code, 0);
    r.copy(payload, 2);
    this._write(encodeFrame(OP.CLOSE, payload));
    // Give the peer a moment to answer, then drop the TCP connection.
    this._closeTimer = setTimeout(() => this.socket.destroy(), 1000);
    this._closeTimer.unref();
    this.socket.end();
  }

  terminate() {
    this.socket.destroy();
    this._finish(1006, 'terminated');
  }

  _fail(code, reason) {
    this.emit('error', new ProtocolError(code, reason));
    this.close(code, reason);
    this._finish(code, reason);
  }

  _finish(code, reason) {
    if (this.readyState === 'closed') return;
    this.readyState = 'closed';
    clearTimeout(this._closeTimer);
    this.emit('close', code, reason);
  }
}

/**
 * Attaches to an http.Server and upgrades requests on `path`.
 * Emits 'connection' (ws, req). Pings every `heartbeatMs` and drops silent clients.
 */
class WebSocketServer extends EventEmitter {
  constructor({ server, path = '/', maxPayload, heartbeatMs = 30000, verifyClient } = {}) {
    super();
    this.clients = new Set();
    this.path = path;
    this.options = { maxPayload };
    this.verifyClient = verifyClient;
    server.on('upgrade', (req, socket, head) => this._handleUpgrade(req, socket, head));
    this._heartbeat = setInterval(() => this._checkAlive(), heartbeatMs);
    this._heartbeat.unref();
  }

  _reject(socket, status, message) {
    socket.end(`HTTP/1.1 ${status} ${message}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  }

  _handleUpgrade(req, socket, head) {
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname !== this.path) return this._reject(socket, 404, 'Not Found');
    const key = req.headers['sec-websocket-key'];
    const upgrade = (req.headers.upgrade || '').toLowerCase();
    if (req.method !== 'GET' || upgrade !== 'websocket' || !key
        || Buffer.from(key, 'base64').length !== 16) {
      return this._reject(socket, 400, 'Bad Request');
    }
    if (req.headers['sec-websocket-version'] !== '13') {
      return socket.end('HTTP/1.1 426 Upgrade Required\r\nSec-WebSocket-Version: 13\r\n\r\n');
    }
    if (this.verifyClient && !this.verifyClient(req)) return this._reject(socket, 403, 'Forbidden');

    socket.write([
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${acceptKey(key)}`,
      '', '',
    ].join('\r\n'));
    socket.setNoDelay(true);

    const ws = new WebSocketConnection(socket, this.options);
    this.clients.add(ws);
    ws.on('close', () => this.clients.delete(ws));
    ws.on('error', () => {}); // protocol errors already close the connection
    this.emit('connection', ws, req);
    // Bytes that arrived together with the handshake belong to the first frames.
    if (head && head.length) ws._receive(head);
  }

  _checkAlive() {
    for (const ws of this.clients) {
      if (!ws.isAlive) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      ws.ping();
    }
  }

  close() {
    clearInterval(this._heartbeat);
    for (const ws of this.clients) ws.close(CLOSE.GOING_AWAY, 'server shutting down');
  }
}

module.exports = {
  WebSocketServer, WebSocketConnection, FrameParser, ProtocolError,
  encodeFrame, encodeMaskedFrame, acceptKey, OP, CLOSE,
};
