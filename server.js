/* =====================================================================
   Torre dos 100 Andares — servidor do multiplayer (Node.js, sem dependências)
   ---------------------------------------------------------------------
   Como rodar:   node server.js        (porta: variável PORT, padrão 3000)
   Ele serve o index.html que estiver na mesma pasta e cuida das salas.

   O que o servidor controla (autoridade):
   - o andar da sala (todos estão sempre no mesmo andar e na mesma área)
   - a vida de cada inimigo (uma barra só, compartilhada por todos)
   - o dano: cada golpe é enviado para cá, validado e descontado aqui
   - as mortes: só o servidor declara que um inimigo morreu
   - a limpeza do andar, a porta, o santuário (loja), a vitória,
     o checkpoint e o "todos caíram" (volta ao checkpoint)
   - quem é o "anfitrião da simulação": o jogador que move a IA dos
     monstros e dos chefes (a IA do jogo existe só no cliente). Se ele
     sair, abrir um menu ou cair, outro jogador assume na hora.

   Protocolo (o mesmo de antes + o canal "mundo"):
   GET  /mp/stream?room=&peer=&by=   eventos (SSE): snap, join, upd, leave, ping, err, w
   POST /mp/presence {room,peer,by,presence}
   POST /mp/leave    {room,peer}
   POST /mp/w        {room,peer,m:[mensagens do mundo]}
   GET  /health
   ===================================================================== */
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = +process.env.PORT || 3000;
const MAX_PLAYERS = +process.env.MAX_PLAYERS || 3;
const PAGE = path.join(__dirname, 'index.html');
const MAX_BODY = 512 * 1024;

const rooms = new Map();          // nome -> sala
let EPOCH = Math.floor(Math.random() * 1e6);   // número de cada andar carregado (nunca se repete)

/* ---------------- utilidades ---------------- */
const now = () => Date.now();
const num = v => (typeof v === 'number' && isFinite(v)) ? v : NaN;
function sse(res, ev, data) {
  try { res.write('event: ' + ev + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) {}
}
function room(name) {
  let r = rooms.get(name);
  if (!r) { r = { name, peers: new Map(), world: null, seq: 0 }; rooms.set(name, r); }
  return r;
}
const bcast = (r, ev, data, except) => { for (const p of r.peers.values()) if (p.res && p.peer !== except) sse(p.res, ev, data); };
const sendTo = (r, peer, ev, data) => { const p = r.peers.get(peer); if (p && p.res) sse(p.res, ev, data); };
const wsend = (r, msg, except) => bcast(r, 'w', msg, except);
const wto = (r, peer, msg) => sendTo(r, peer, 'w', msg);

/* ---------------- mundo compartilhado ---------------- */
function newWorld(F) {
  return {
    F, ep: 0, zone: 'm', phase: 'play', host: null,
    en: new Map(),                  // id -> {hp, mhp, z, alive}
    rost: {},                       // zona -> {list, x} (para quem entra no meio)
    clear: { m: false, s: false },
    cp: F,                          // checkpoint: andar para onde a sala volta se todos caírem
    ready: new Set(), shopT: 0,
    sr: -1,                         // tema da sala secreta aberta
    hpDirty: new Map(), acks: new Map(),
    downSince: 0, t0: now()
  };
}
/* jogadores dentro do mundo atual (já carregaram este andar) */
function inWorld(r, W) {
  const a = [];
  for (const p of r.peers.values()) {
    const d = p.presence || {};
    if (p.res && (d.s === 1 || d.s === 2) && d.w === W.ep) a.push(p);
  }
  return a;
}
/* pode simular: conectado, de pé e jogando (sem menu aberto) */
const canHost = p => { const d = p.presence || {}; return !!(p.res && d.s === 1 && d.pl === 1); };

function pickHost(r, force) {
  const W = r.world; if (!W) return;
  const cur = W.host && r.peers.get(W.host);
  if (cur && canHost(cur, W) && !force) return;
  let best = null;
  for (const p of r.peers.values()) if (canHost(p, W) && (!best || p.joinedAt < best.joinedAt)) best = p;
  const h = best ? best.peer : null;
  if (h !== W.host) {
    W.host = h;
    wsend(r, { k: 'host', ep: W.ep, host: h, need: !W.rost[W.zone] });
  }
}

function floorMsg(W, extra) {
  return Object.assign({ k: 'floor', F: W.F, ep: W.ep, host: W.host, cp: W.cp, zone: W.zone, phase: W.phase }, extra || {});
}
function goFloor(r, F, extra) {
  const W = r.world;
  W.F = F; W.ep = ++EPOCH; W.zone = 'm'; W.phase = 'play';
  W.en.clear(); W.rost = {}; W.clear = { m: false, s: false }; W.ready.clear(); W.shopT = 0; W.sr = -1;
  W.hpDirty.clear(); W.downSince = 0;
  pickHost(r);
  wsend(r, floorMsg(W, extra));
}

/* lista de inimigos com a vida que o servidor tem agora (para quem entra no meio) */
function rosterNow(W, z) {
  const R = W.rost[z]; if (!R) return null;
  const list = [];
  for (const o of R.list) {
    const s = W.en.get(o.__i);
    if (!s || !s.alive) continue;
    list.push(Object.assign({}, o, { hp: s.hp, mhp: s.mhp }));
  }
  return { k: 'roster', ep: W.ep, z, list, x: R.x };
}

function kill(r, id, by) {
  const W = r.world, s = W.en.get(id);
  if (!s || !s.alive) return;
  s.alive = false; s.hp = 0;
  W.hpDirty.delete(id);
  wsend(r, { k: 'kill', ep: W.ep, id, by });
  let left = 0;
  for (const q of W.en.values()) if (q.z === s.z && q.alive) left++;
  if (!left && !W.clear[s.z]) {
    W.clear[s.z] = true;
    if (s.z === 'm' && W.F % 5 === 0) W.cp = W.F + 1;     /* checkpoint salvo */
    wsend(r, { k: 'clear', ep: W.ep, z: s.z, cp: W.cp });
  }
}

function onWorldMsg(r, peer, m) {
  if (!m || typeof m !== 'object') return;
  const k = m.k;
  let W = r.world;

  if (k === 'start') {                     /* alguém apertou Jogar/Continuar */
    const F = Math.max(1, Math.min(100, (m.F | 0) || 1));
    const others = W ? inWorld(r, W).filter(p => p.peer !== peer) : [];
    if (!W || W.phase === 'win' || !others.length) {
      r.world = W = newWorld(F);
      goFloor(r, F);
    } else {
      /* entra no mundo que já está rolando */
      wto(r, peer, floorMsg(W, { join: 1 }));
      const rm = rosterNow(W, 'm'); if (rm) wto(r, peer, rm);
      if (W.zone === 's') {
        wto(r, peer, { k: 'zone', ep: W.ep, z: 's', th: W.sr });
        const rs = rosterNow(W, 's'); if (rs) wto(r, peer, rs);
      }
      if (W.phase === 'shop') wto(r, peer, { k: 'shop', ep: W.ep, F: W.F });
      if (W.host) wto(r, W.host, { k: 'kf' });
    }
    return;
  }
  if (!W) return;
  if (m.ep !== undefined && m.ep !== W.ep) return;   /* mensagem de um andar que já passou */

  switch (k) {
    case 'roster': {                       /* o anfitrião criou os inimigos do andar/área */
      if (peer !== W.host) return;
      const z = m.z === 's' ? 's' : 'm';
      if (z !== W.zone || W.rost[z] || !Array.isArray(m.list)) return;
      const list = [];
      for (const o of m.list.slice(0, 80)) {
        if (!o || typeof o.__i !== 'string') continue;
        const mhp = num(o.mhp), hp = num(o.hp);
        if (!(mhp > 0)) continue;
        W.en.set(o.__i, { hp: Math.min(mhp, hp > 0 ? hp : mhp), mhp, z, alive: true });
        list.push(o);
      }
      W.rost[z] = { list, x: m.x || null };
      W.clear[z] = false;
      wsend(r, rosterNow(W, z));
      if (!list.length) { W.clear[z] = true; wsend(r, { k: 'clear', ep: W.ep, z, cp: W.cp }); }
      return;
    }
    case 'dmg': {                          /* dano causado por um jogador */
      if (!Array.isArray(m.l)) return;
      for (const it of m.l.slice(0, 120)) {
        if (!Array.isArray(it)) continue;
        const id = it[0], a = num(it[1]);
        const s = W.en.get(id);
        if (!s || !s.alive || s.z !== W.zone || !(a > 0)) continue;
        s.hp -= Math.min(a, s.mhp);        /* um envio nunca tira mais que a vida máxima */
        if (s.hp <= 0) kill(r, id, peer); else W.hpDirty.set(id, s.hp);
      }
      if (typeof m.q === 'number') W.acks.set(peer, m.q);
      return;
    }
    case 'door': {                         /* alguém passou pela porta aberta */
      if (W.phase !== 'play' || W.zone !== 'm' || !W.clear.m) return;
      if (W.F >= 100) { W.phase = 'win'; wsend(r, { k: 'win', ep: W.ep, F: W.F }); return; }
      if (W.F % 5 === 0) { W.phase = 'shop'; W.ready.clear(); W.shopT = 0; wsend(r, { k: 'shop', ep: W.ep, F: W.F }); return; }
      goFloor(r, W.F + 1);
      return;
    }
    case 'ready': {                        /* pronto para subir (santuário) */
      if (W.phase !== 'shop') return;
      W.ready.add(peer);
      if (!W.shopT) W.shopT = now();
      checkShop(r);
      return;
    }
    case 'srin': {                         /* entrar na sala secreta: a sala toda vai junto */
      if (W.phase !== 'play' || W.zone !== 'm') return;
      const th = m.th | 0; if (th < 0 || th > 9) return;
      W.zone = 's'; W.sr = th; W.clear.s = false; delete W.rost.s;
      for (const [id, s] of W.en) if (s.z === 's') W.en.delete(id);
      wsend(r, { k: 'zone', ep: W.ep, z: 's', th });
      pickHost(r);
      if (W.host) wto(r, W.host, { k: 'host', ep: W.ep, host: W.host, need: true });
      return;
    }
    case 'srout': {                        /* sair da sala secreta: todos voltam ao andar */
      if (W.zone !== 's') return;
      W.zone = 'm';
      for (const [id, s] of W.en) if (s.z === 's') W.en.delete(id);
      delete W.rost.s;
      wsend(r, { k: 'zone', ep: W.ep, z: 'm' });
      if (W.host) wto(r, W.host, { k: 'kf' });
      return;
    }
    case 'snap': {                         /* estado dos monstros, vindo do anfitrião */
      if (peer !== W.host || m.z !== W.zone) return;
      wsend(r, m, peer);
      return;
    }
    case 'to': {                           /* recado para um jogador (golpe recebido, empurrão, efeito) */
      const to = typeof m.to === 'string' ? m.to : null;
      if (!to || !r.peers.has(to) || !m.m || typeof m.m !== 'object') return;
      if (m.m.k === 'hurt' || m.m.k === 'pf') { if (peer !== W.host) return; }   /* só quem simula os monstros bate nos jogadores */
      wto(r, to, Object.assign({}, m.m, { k: m.m.k, from: peer, ep: W.ep }));
      return;
    }
    case 'kfreq': { if (W.host) wto(r, W.host, { k: 'kf' }); return; }
  }
}

function checkShop(r) {
  const W = r.world; if (!W || W.phase !== 'shop') return;
  const ins = inWorld(r, W);
  const need = ins.length;
  const have = ins.filter(p => W.ready.has(p.peer)).length;
  wsend(r, { k: 'rdy', ep: W.ep, n: have, of: need });
  if ((need > 0 && have >= need) || (W.shopT && now() - W.shopT > 90000) || need === 0) goFloor(r, W.F + 1);
}

/* relógio do servidor: envia vidas, troca de anfitrião, "todos caíram", santuário */
setInterval(() => {
  for (const r of rooms.values()) {
    const W = r.world; if (!W) continue;
    if (W.hpDirty.size || W.acks.size) {
      const h = {}; for (const [id, v] of W.hpDirty) h[id] = Math.round(v * 100) / 100;
      const a = {}; for (const [p, q] of W.acks) a[p] = q;
      W.hpDirty.clear(); W.acks.clear();
      wsend(r, { k: 'hp', ep: W.ep, h, a });
    }
  }
}, 50);
setInterval(() => {
  for (const r of rooms.values()) {
    const W = r.world; if (!W) continue;
    pickHost(r);
    if (W.phase === 'shop') checkShop(r);
    /* todos os jogadores do mundo caídos ao mesmo tempo: a sala volta ao checkpoint */
    if (W.phase === 'play') {
      const ins = inWorld(r, W);
      const down = ins.length > 0 && ins.every(p => p.presence.s === 2);
      if (!down) W.downSince = 0;
      else if (!W.downSince) W.downSince = now();
      else if (now() - W.downSince > 1500) goFloor(r, W.cp, { wipe: 1 });
    }
  }
}, 250);

/* ---------------- salas e presença ---------------- */
function leavePeer(r, peer) {
  const p = r.peers.get(peer); if (!p) return;
  r.peers.delete(peer);
  if (p.res) { try { p.res.end(); } catch (e) {} }
  bcast(r, 'leave', { peer });
  if (r.world) {
    r.world.ready.delete(peer);
    if (r.world.host === peer) pickHost(r, true);
    if (r.world.phase === 'shop') checkShop(r);
  }
  if (!r.peers.size) rooms.delete(r.name);
}

function body(req) {
  return new Promise((ok, no) => {
    let s = '', n = 0;
    req.on('data', c => { n += c.length; if (n > MAX_BODY) { no(new Error('big')); req.destroy(); } else s += c; });
    req.on('end', () => { try { ok(JSON.parse(s || '{}')); } catch (e) { no(e); } });
    req.on('error', no);
  });
}
const okName = s => typeof s === 'string' && /^[a-z0-9_-]{1,40}$/i.test(s);

const server = http.createServer(async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Max-Age', '86400');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const u = new URL(req.url, 'http://x');

  if (req.method === 'GET' && (u.pathname === '/' || u.pathname === '/index.html')) {
    fs.readFile(PAGE, (e, b) => {
      if (e) { res.writeHead(404); return res.end('index.html não encontrado'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(b);
    });
    return;
  }
  if (u.pathname === '/mp/caps') { res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end('{"world":1,"max":' + MAX_PLAYERS + '}'); }
  if (u.pathname === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }

  if (req.method === 'GET' && u.pathname === '/mp/stream') {
    const name = u.searchParams.get('room'), peer = u.searchParams.get('peer'), by = u.searchParams.get('by');
    if (!okName(name) || !okName(peer) || !okName(by)) { res.writeHead(400); return res.end(); }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', 'Connection': 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.write('retry: 2000\n\n');
    const r = room(name);
    let p = r.peers.get(peer);
    if (!p && r.peers.size >= MAX_PLAYERS) { sse(res, 'err', { code: 'full' }); return res.end(); }
    if (p) { if (p.res && p.res !== res) { try { p.res.end(); } catch (e) {} } p.res = res; }
    else { p = { peer, by, presence: {}, res, joinedAt: now() + (r.seq++) / 1000 }; r.peers.set(peer, p); bcast(r, 'join', { peer, by }, peer); }
    if (res.socket) { res.socket.setNoDelay(true); res.socket.setKeepAlive(true); }
    sse(res, 'snap', { peers: [...r.peers.values()].map(q => ({ peer: q.peer, by: q.by, presence: q.presence })) });
    const ping = setInterval(() => sse(res, 'ping', {}), 15000);
    req.on('close', () => {
      clearInterval(ping);
      const c = r.peers.get(peer);
      if (c && c.res === res) leavePeer(r, peer);
    });
    return;
  }

  if (req.method === 'POST' && u.pathname.startsWith('/mp/')) {
    let d; try { d = await body(req); } catch (e) { res.writeHead(400); return res.end(); }
    const r = rooms.get(d.room), p = r && r.peers.get(d.peer);
    if (u.pathname === '/mp/leave') { if (p) leavePeer(r, d.peer); res.writeHead(200); return res.end('{}'); }
    if (!p) { res.writeHead(404); return res.end('{}'); }
    if (u.pathname === '/mp/presence') {
      if (!d.presence || typeof d.presence !== 'object' || JSON.stringify(d.presence).length > 4096) { res.writeHead(400); return res.end(); }
      p.presence = d.presence;
      bcast(r, 'upd', { peer: d.peer, presence: d.presence });
      res.writeHead(200); return res.end('{}');
    }
    if (u.pathname === '/mp/w') {
      if (Array.isArray(d.m)) for (const m of d.m.slice(0, 200)) { try { onWorldMsg(r, d.peer, m); } catch (e) { console.error('mundo', e); } }
      res.writeHead(200); return res.end('{}');
    }
  }
  res.writeHead(404); res.end();
});
server.keepAliveTimeout = 65000;
server.listen(PORT, () => console.log('Torre dos 100 Andares: servidor na porta ' + PORT));
