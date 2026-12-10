const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const SIZES = [2, 3, 4];
const MAX_TEXT = 500;
const RATE_WINDOW_MS = 4000;
const RATE_LIMIT = 6;
const REPORT_THRESHOLD = 2;
const REPORT_WINDOW_MS = 60 * 60 * 1000;
const BAN_MS = 24 * 60 * 60 * 1000;

const indexHtml = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer'
  });
  res.end(indexHtml);
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });

const rooms = new Map();
const queues = { 2: [], 3: [], 4: [] };
const bans = new Map();
const reports = new Map();
let nextClientId = 1;
let nextRoomId = 1;

function send(client, payload) {
  if (client.ws.readyState === 1) client.ws.send(JSON.stringify(payload));
}

function broadcast(room, payload, except) {
  for (const member of room.members) {
    if (member !== except) send(member, payload);
  }
}

function publicInfo(client) {
  return { id: client.id, slot: client.slot, country: client.country };
}

function freeSlot(room) {
  const used = new Set([...room.members].map((m) => m.slot));
  for (let i = 0; i < room.size; i++) if (!used.has(i)) return i;
  return -1;
}

function addToRoom(room, client) {
  client.slot = freeSlot(room);
  client.room = room;
  room.members.add(client);
  send(client, {
    t: 'matched',
    you: publicInfo(client),
    members: [...room.members].filter((m) => m !== client).map(publicInfo),
    infinite: room.infinite,
    size: room.size
  });
  broadcast(room, { t: 'peer_join', peer: publicInfo(client) }, client);
}

function createRoom(infinite, size) {
  const room = { id: nextRoomId++, infinite, size, members: new Set() };
  rooms.set(room.id, room);
  return room;
}

function removeFromQueue(client) {
  for (const size of SIZES) {
    const i = queues[size].indexOf(client);
    if (i !== -1) queues[size].splice(i, 1);
  }
}

function leaveRoom(client) {
  const room = client.room;
  if (!room) return;
  room.members.delete(client);
  client.room = null;
  broadcast(room, { t: 'peer_leave', id: client.id });
  if (room.members.size === 0) rooms.delete(room.id);
}

function detach(client) {
  removeFromQueue(client);
  leaveRoom(client);
  client.mode = null;
}

function joinNormal(client) {
  const queue = queues[client.size];
  queue.push(client);
  send(client, { t: 'waiting' });
  while (queue.length >= client.size) {
    const group = queue.splice(0, client.size);
    const room = createRoom(false, client.size);
    group.forEach((member) => addToRoom(room, member));
  }
}

function joinInfinite(client) {
  let target = null;
  for (const room of rooms.values()) {
    if (room.infinite && room.size === client.size && room.members.size > 0 && room.members.size < room.size) {
      if (!target || room.members.size > target.members.size) target = room;
    }
  }
  if (target) {
    addToRoom(target, client);
    return;
  }
  const room = createRoom(true, client.size);
  addToRoom(room, client);
  send(client, { t: 'waiting' });
}

function sanitizeCountry(value) {
  return typeof value === 'string' && /^[A-Z]{2}$/.test(value) ? value : '';
}

function handleJoin(client, data) {
  detach(client);
  client.country = sanitizeCountry(data.country);
  client.size = SIZES.includes(data.size) ? data.size : 3;
  client.mode = data.mode === 'infinite' ? 'infinite' : 'normal';
  if (client.mode === 'infinite') joinInfinite(client);
  else joinNormal(client);
}

function handleMessage(client, data) {
  if (!client.room || typeof data.text !== 'string') return;
  const now = Date.now();
  client.stamps = client.stamps.filter((s) => now - s < RATE_WINDOW_MS);
  if (client.stamps.length >= RATE_LIMIT) {
    send(client, { t: 'slow' });
    return;
  }
  client.stamps.push(now);
  const text = data.text.replace(/\s+/g, ' ').trim().slice(0, MAX_TEXT);
  if (!text) return;
  for (const member of client.room.members) {
    if (member !== client && !member.blocked.has(client.id)) send(member, { t: 'msg', from: client.id, text });
  }
}

function clientIp(req) {
  const forwarded = req.headers['x-forwarded-for'];
  if (forwarded) return forwarded.split(',')[0].trim();
  return req.socket.remoteAddress || 'unknown';
}

function isBanned(ip) {
  const until = bans.get(ip);
  if (!until) return false;
  if (until < Date.now()) {
    bans.delete(ip);
    return false;
  }
  return true;
}

function handleReport(client, data) {
  if (!client.room) return;
  let target = null;
  for (const member of client.room.members) if (member.id === data.id) target = member;
  if (!target || target === client) return;
  client.blocked.add(target.id);
  const now = Date.now();
  const log = (reports.get(target.ip) || []).filter((r) => now - r.at < REPORT_WINDOW_MS);
  if (!log.some((r) => r.by === client.ip)) log.push({ by: client.ip, at: now });
  reports.set(target.ip, log);
  if (log.length >= REPORT_THRESHOLD) {
    bans.set(target.ip, now + BAN_MS);
    reports.delete(target.ip);
    send(target, { t: 'banned' });
    target.ws.close();
  }
}

function onlineCount() {
  return wss.clients.size;
}

function broadcastOnline() {
  const payload = JSON.stringify({ t: 'online', n: onlineCount() });
  for (const ws of wss.clients) if (ws.readyState === 1) ws.send(payload);
}

wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  if (isBanned(ip)) {
    ws.send(JSON.stringify({ t: 'banned' }));
    ws.close();
    return;
  }
  const client = {
    ip,
    blocked: new Set(),
    id: nextClientId++,
    ws,
    room: null,
    slot: -1,
    country: '',
    mode: null,
    size: 3,
    stamps: [],
    alive: true
  };
  ws.__client = client;

  ws.on('pong', () => {
    client.alive = true;
  });

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!data || typeof data.t !== 'string') return;
    if (data.t === 'join') handleJoin(client, data);
    else if (data.t === 'msg') handleMessage(client, data);
    else if (data.t === 'typing' && client.room) broadcast(client.room, { t: 'typing', from: client.id }, client);
    else if (data.t === 'report') handleReport(client, data);
    else if (data.t === 'leave') detach(client);
  });

  ws.on('close', () => {
    detach(client);
    broadcastOnline();
  });

  ws.on('error', () => ws.terminate());

  send(client, { t: 'online', n: onlineCount() });
  broadcastOnline();
});

setInterval(() => {
  for (const ws of wss.clients) {
    const client = ws.__client;
    if (client && !client.alive) {
      ws.terminate();
      continue;
    }
    if (client) client.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => {
  console.log('ThreeStrangers running on port ' + PORT);
});
