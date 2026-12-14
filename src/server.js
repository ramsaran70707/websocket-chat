'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { WebSocketServer } = require('./websocket');
const { ChatServer } = require('./chat');

const PUBLIC = path.join(__dirname, '..', 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };

function createServer(options = {}) {
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, clients: wss.clients.size }));
    }
    const file = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
    const full = path.normalize(path.join(PUBLIC, file));
    if (!full.startsWith(PUBLIC + path.sep)) {
      res.writeHead(403);
      return res.end();
    }
    fs.readFile(full, (err, data) => {
      if (err) {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        return res.end('Not found');
      }
      res.writeHead(200, { 'Content-Type': TYPES[path.extname(full)] || 'application/octet-stream' });
      res.end(data);
    });
  });
  const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 64 * 1024, ...options.ws });
  const chat = new ChatServer(wss, options.chat);
  return { server, wss, chat };
}

if (require.main === module) {
  const port = Number(process.env.PORT) || 8080;
  const { server, wss } = createServer();
  server.listen(port, () => console.log(`Chat running at http://localhost:${port}`));
  const shutdown = () => {
    wss.close();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 1500).unref();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = { createServer };
