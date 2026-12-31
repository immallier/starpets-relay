const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const KEY = process.env.RELAY_KEY || '';

let client = null;
const pending = new Map();

function log(...a) {
  console.log(new Date().toISOString(), ...a);
}

const server = http.createServer((req, res) => {
  if (req.url === '/__health') {
    res.writeHead(200, { 'content-type': 'text/plain' });
    res.end('ok');
    return;
  }
  if (!client || client.readyState !== 1) {
    res.writeHead(502, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('relay offline');
    return;
  }
  const chunks = [];
  let size = 0;
  req.on('data', (c) => {
    size += c.length;
    if (size > 20 * 1024 * 1024) {
      req.destroy();
      return;
    }
    chunks.push(c);
  });
  req.on('end', () => {
    const id = crypto.randomBytes(8).toString('hex');
    const body = Buffer.concat(chunks).toString('base64');
    const entry = { req, res, headersSent: false };
    pending.set(id, entry);
    res.on('close', () => {
      if (!res.writableEnded) {
        pending.delete(id);
        try { client && client.send(JSON.stringify({ type: 'abort', id })); } catch {}
      }
    });
    try {
      client.send(JSON.stringify({
        type: 'req', id, method: req.method, url: req.url, headers: req.headers, body
      }));
    } catch (e) {
      pending.delete(id);
      res.writeHead(502, { 'content-type': 'text/plain' });
      res.end('relay send failed');
    }
  });
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 * 1024 });

server.on('upgrade', (req, socket, head) => {
  let u;
  try { u = new URL(req.url, 'http://x'); } catch { socket.destroy(); return; }
  if (u.pathname !== '/__tunnel' || !KEY || u.searchParams.get('key') !== KEY) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  log('client connected');
  if (client && client !== ws) {
    try { client.close(); } catch {}
  }
  client = ws;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    const p = pending.get(msg.id);
    if (!p) return;
    const { res } = p;
    if (msg.type === 'res') {
      const h = {};
      for (const [k, v] of Object.entries(msg.headers || {})) {
        const lk = k.toLowerCase();
        if (['connection', 'keep-alive', 'transfer-encoding', 'content-length',
             'upgrade', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer'].includes(lk)) continue;
        h[k] = v;
      }
      try {
        res.writeHead(msg.status || 502, h);
        p.headersSent = true;
      } catch {}
    } else if (msg.type === 'chunk') {
      if (p.headersSent) {
        try { res.write(Buffer.from(msg.data, 'base64')); } catch {}
      }
    } else if (msg.type === 'end') {
      pending.delete(msg.id);
      try { res.end(); } catch {}
    } else if (msg.type === 'error') {
      pending.delete(msg.id);
      try {
        if (!p.headersSent) {
          res.writeHead(502, { 'content-type': 'text/plain' });
          res.end('upstream error');
        } else {
          res.end();
        }
      } catch {}
    }
  });
  ws.on('close', () => {
    log('client disconnected');
    if (client === ws) client = null;
    for (const [id, p] of pending) {
      pending.delete(id);
      try {
        if (!p.headersSent) {
          p.res.writeHead(502, { 'content-type': 'text/plain' });
          p.res.end('relay disconnected');
        } else {
          p.res.end();
        }
      } catch {}
    }
  });
  ws.on('error', () => {});
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch {}
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 20000).unref();

server.listen(PORT, '0.0.0.0', () => log('relay listening on ' + PORT));
