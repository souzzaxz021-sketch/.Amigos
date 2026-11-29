// Torre dos 100 Andares: servidor do jogo e das salas de multiplayer.
// Não usa nenhum pacote externo. Basta Node.js 18 ou mais novo.
//   node server.js   ->   http://localhost:3000
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const PAGE = fs.readFileSync(path.join(__dirname, 'index.html'));

const MAX_PEERS = 3;     // jogadores por sala (máximo: 3)
const MAX_BODY = 4096;   // bytes; a presença de cada jogador é bem menor que isso
const ROOM_RE = /^[a-z0-9-]{3,32}$/;
// Quem pode chamar o servidor a partir de outro endereço (ex.: https://usuario.github.io).
const CORS_ORIGIN = process.env.CORS_ORIGIN || '*';
const ID_RE = /^[a-z0-9]{8,40}$/;

// sala -> Map(id do jogador -> { by, presence, res, beat })
const rooms = new Map();

const isStr = (v, re) => typeof v === 'string' && re.test(v);

function sendEvent(res, event, data) {
  if (res.writableEnded || res.destroyed) return;
  try { res.write('event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) {}
}

function broadcast(room, fromId, event, data) {
  for (const [id, p] of room) if (id !== fromId) sendEvent(p.res, event, data);
}

function text(res, code, msg) {
  res.writeHead(code, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(msg);
}

// GET /mp/stream?room=...&peer=...&by=...
// Eventos enviados: snap (quem está na sala), join, upd (presença), leave, err.
function openStream(req, res, url) {
  const name = url.searchParams.get('room') || '';
  const peer = url.searchParams.get('peer') || '';
  const by = url.searchParams.get('by') || '';
  if (!isStr(name, ROOM_RE) || !isStr(peer, ID_RE) || !isStr(by, ID_RE)) {
    return text(res, 400, 'parâmetros inválidos');
  }

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.on('error', () => {});
  req.socket.setNoDelay(true);

  let room = rooms.get(name);
  if (!room) { room = new Map(); rooms.set(name, room); }

  // Mesmo jogador reconectando (queda de rede): a conexão antiga é substituída.
  const old = room.get(peer);
  if (old) {
    clearInterval(old.beat);
    room.delete(peer);
    try { old.res.end(); } catch (e) {}
  } else if (room.size >= MAX_PEERS) {
    sendEvent(res, 'err', { code: 'full' });
    return res.end();
  }

  const entry = { by, presence: null, res, beat: null };
  room.set(peer, entry);
  sendEvent(res, 'snap', {
    peers: [...room].map(([id, p]) => ({ peer: id, by: p.by, presence: p.presence || {} })),
  });
  broadcast(room, peer, 'join', { peer, by });

  // Um "ping" a cada 15 s mantém a conexão viva e permite ao jogo saber que ela ainda funciona.
  entry.beat = setInterval(() => sendEvent(res, 'ping', {}), 15000);

  res.on('close', () => {
    clearInterval(entry.beat);
    if (room.get(peer) !== entry) return; // já foi substituído por outra conexão
    room.delete(peer);
    broadcast(room, peer, 'leave', { peer });
    if (room.size === 0 && rooms.get(name) === room) rooms.delete(name);
  });
}

function readJson(req, res, done) {
  const chunks = [];
  let size = 0, tooBig = false;
  req.on('data', (c) => {
    if (tooBig) return;
    size += c.length;
    if (size > MAX_BODY) { tooBig = true; text(res, 413, 'dados grandes demais'); return; }
    chunks.push(c);
  });
  req.on('end', () => {
    if (tooBig) return;
    let d = null;
    try { d = JSON.parse(Buffer.concat(chunks).toString('utf8')); } catch (e) {}
    done(d);
  });
}

// POST /mp/presence  { room, peer, by, presence }
function postPresence(req, res) {
  readJson(req, res, (d) => {
    const ok = d && isStr(d.room, ROOM_RE) && isStr(d.peer, ID_RE) &&
      d.presence && typeof d.presence === 'object' && !Array.isArray(d.presence);
    if (!ok) return text(res, 400, 'dados inválidos');
    const room = rooms.get(d.room);
    const entry = room && room.get(d.peer);
    if (!entry) return text(res, 404, 'jogador não está na sala');
    entry.presence = d.presence;
    broadcast(room, d.peer, 'upd', { peer: d.peer, presence: d.presence });
    res.writeHead(204);
    res.end();
  });
}

// POST /mp/leave  { room, peer }
function postLeave(req, res) {
  readJson(req, res, (d) => {
    const room = d ? rooms.get(d.room) : null;
    const entry = room ? room.get(d.peer) : null;
    if (entry) { try { entry.res.end(); } catch (e) {} }
    res.writeHead(204);
    res.end();
  });
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  const p = url.pathname;
  res.setHeader('Access-Control-Allow-Origin', CORS_ORIGIN);
  if (req.method === 'OPTIONS') {
    // Pedido prévio do navegador, enviado antes do POST em JSON quando a página está em outro endereço.
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    res.setHeader('Access-Control-Max-Age', '86400');
    res.writeHead(204);
    return res.end();
  }
  if (req.method === 'GET' && (p === '/' || p === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return res.end(PAGE);
  }
  if (req.method === 'GET' && p === '/health') return text(res, 200, 'ok');
  if (req.method === 'GET' && p === '/mp/stream') return openStream(req, res, url);
  if (req.method === 'POST' && p === '/mp/presence') return postPresence(req, res);
  if (req.method === 'POST' && p === '/mp/leave') return postLeave(req, res);
  text(res, 404, 'não encontrado');
});

server.listen(PORT, () => console.log('Torre dos 100 Andares rodando em http://localhost:' + PORT));
