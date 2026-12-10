const express = require('express');
const http = require('http');
const crypto = require('crypto');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*', methods: ['GET', 'POST'] }, transports: ['websocket', 'polling'] });

const players = new Map(), waiting = new Set(), matches = new Map(), rooms = new Map();
let queueTimer = null, matchSequence = 1;
const MAX_PLAYERS = 60, SOLO_WAIT_MS = 45000, GROUP_SETTLE_MS = 3000;

app.get('/', (_req, res) => res.status(200).send('Servidor Zona Royale funcionando!'));
app.get('/health', (_req, res) => res.status(200).json({
  status: 'online', players: players.size, waiting: waiting.size, matches: matches.size,
  rooms: [...rooms.values()].filter(r => r.status === 'waiting').length
}));

function playerSnapshot(id) {
  const p = players.get(id);
  return p ? { id, nm: p.nm, x: p.x, y: p.y, z: p.z, a: p.a, al: p.al, dn: p.dn } : null;
}
function roomSnapshot(r) {
  return { id: r.id, name: r.name, hostId: r.hostId, members: [...r.members].map(id => players.get(id)?.nm || 'Jogador'),
    host: players.get(r.hostId)?.nm || 'Líder', players: r.members.size, capacity: r.capacity,
    bots: r.bots, mode: r.mode, private: r.private, status: r.status };
}
function broadcastRoomList() {
  io.emit('room-list', [...rooms.values()].filter(r => !r.private && r.status === 'waiting').map(roomSnapshot));
}
function scheduleQueueStart() {
  if (queueTimer) clearTimeout(queueTimer);
  if (!waiting.size) { queueTimer = null; return; }
  queueTimer = setTimeout(startQueuedMatches, waiting.size >= 2 ? GROUP_SETTLE_MS : SOLO_WAIT_MS);
}
function startQueuedMatches() {
  queueTimer = null;
  const ids = [...waiting].filter(id => players.has(id) && !players.get(id).matchId && !players.get(id).roomId);
  ids.forEach(id => waiting.delete(id));
  for (let i = 0; i < ids.length; i += MAX_PLAYERS) {
    const group = ids.slice(i, i + MAX_PLAYERS);
    if (!group.length) continue;
    const matchId = `zr-${Date.now().toString(36)}-${matchSequence++}`, roomName = `match:${matchId}`;
    const match = { id: matchId, room: roomName, players: new Map() };
    matches.set(matchId, match);
    for (const id of group) {
      const p = players.get(id); if (!p) continue;
      p.matchId = matchId; match.players.set(id, p);
      io.sockets.sockets.get(id)?.join(roomName);
    }
    const snapshots = [...match.players.keys()].map(playerSnapshot).filter(Boolean);
    for (const id of match.players.keys()) io.to(id).emit('match-start', {
      matchId, players: snapshots, bots: Math.max(0, MAX_PLAYERS - snapshots.length)
    });
    console.log(`Partida ${matchId} iniciada com ${match.players.size} jogador(es).`);
  }
  if (waiting.size) scheduleQueueStart();
}
function removeFromMatch(socket) {
  const p = players.get(socket.id);
  if (!p?.matchId) return;
  const match = matches.get(p.matchId);
  if (match) {
    match.players.delete(socket.id);
    socket.to(match.room).emit('jogador-saiu', socket.id);
    if (!match.players.size) matches.delete(match.id);
  }
  p.matchId = null;
}
function leaveCustomRoom(socket, notify = true) {
  const p = players.get(socket.id);
  if (!p?.roomId) return;
  const room = rooms.get(p.roomId);
  if (room) {
    room.members.delete(socket.id);
    socket.leave(`custom:${room.id}`);
    if (room.countdown) { clearTimeout(room.countdown); room.status = 'waiting'; room.countdown = null; }
    if (!room.members.size) rooms.delete(room.id);
    else {
      if (room.hostId === socket.id) room.hostId = room.members.values().next().value;
      io.to(`custom:${room.id}`).emit('room-update', roomSnapshot(room));
      broadcastRoomList();
    }
  }
  p.roomId = null;
  if (notify) socket.emit('room-left', { ok: true });
}
function startCustomRoom(room) {
  if (!room || room.status !== 'waiting') return;
  if (room.countdown) clearTimeout(room.countdown);
  room.status = 'starting';
  const matchId = `zr-room-${room.id}`, matchRoom = `match:${matchId}`;
  const match = { id: matchId, room: matchRoom, players: new Map(), customRoomId: room.id };
  for (const id of room.members) {
    const p = players.get(id); if (!p) continue;
    p.matchId = matchId; match.players.set(id, p);
    const sock = io.sockets.sockets.get(id);
    if (sock) { sock.leave(`custom:${room.id}`); sock.join(matchRoom); }
  }
  matches.set(matchId, match);
  const snapshots = [...match.players.keys()].map(playerSnapshot).filter(Boolean);
  const payload = { matchId, roomId: room.id, roomName: room.name, players: snapshots,
    bots: Math.max(0, Math.min(room.bots, room.capacity - snapshots.length)), capacity: room.capacity, mode: room.mode };
  for (const id of match.players.keys()) io.to(id).emit('match-start', payload);
  rooms.delete(room.id);
  broadcastRoomList();
  console.log(`Sala ${room.id} iniciada com ${snapshots.length} jogador(es).`);
}

io.on('connection', socket => {
  players.set(socket.id, { id: socket.id, nm: 'Jogador', x: 0, y: 0, z: 0, a: 0, al: 1, dn: false, matchId: null, roomId: null });
  console.log('Jogador conectado:', socket.id);

  socket.on('matchmaking-join', data => {
    const p = players.get(socket.id);
    if (!p || p.matchId || p.roomId) return;
    p.nm = String(data?.name || 'Jogador').slice(0, 20);
    waiting.add(socket.id);
    for (const id of waiting) io.to(id).emit('matchmaking-status', { players: waiting.size, needed: 2 });
    scheduleQueueStart();
  });
  socket.on('matchmaking-cancel', () => { waiting.delete(socket.id); if (queueTimer) scheduleQueueStart(); });

  socket.on('room-list', () => socket.emit('room-list',
    [...rooms.values()].filter(r => !r.private && r.status === 'waiting').map(roomSnapshot)));

  socket.on('room-create', (data = {}) => {
    const p = players.get(socket.id);
    if (!p || p.matchId || p.roomId) return socket.emit('room-error', { message: 'Você já está em uma sala ou partida.' });
    waiting.delete(socket.id);
    const capacity = Math.max(2, Math.min(MAX_PLAYERS, Number(data.capacity) || 4));
    const isPrivate = !!data.private;
    const id = crypto.randomBytes(3).toString('hex').toUpperCase();
    const room = { id, name: String(data.name || `Sala de ${p.nm}`).trim().slice(0, 28) || `Sala de ${p.nm}`,
      hostId: socket.id, members: new Set([socket.id]), capacity,
      bots: Math.max(0, Math.min(capacity - 1, Number(data.bots) || 0)),
      mode: ['solo', 'duo', 'squad'].includes(data.mode) ? data.mode : 'squad',
      private: isPrivate, password: isPrivate ? String(data.password || '').slice(0, 24) : '',
      status: 'waiting', countdown: null };
    rooms.set(id, room); p.nm = String(data.playerName || p.nm).slice(0, 20); p.roomId = id;
    socket.join(`custom:${id}`);
    socket.emit('room-created', roomSnapshot(room));
    socket.to(`custom:${id}`).emit('room-update', roomSnapshot(room));
    broadcastRoomList();
  });

  socket.on('room-join', (data = {}) => {
    const p = players.get(socket.id), room = rooms.get(String(data.roomId || '').toUpperCase());
    if (!p || p.matchId || p.roomId) return socket.emit('room-error', { message: 'Você já está em uma sala ou partida.' });
    if (!room || room.status !== 'waiting') return socket.emit('room-error', { message: 'Essa sala não está disponível.' });
    if (room.private && String(data.password || '') !== room.password) return socket.emit('room-error', { message: 'Senha da sala incorreta.' });
    if (room.members.size >= room.capacity) return socket.emit('room-error', { message: 'A sala está cheia.' });
    p.nm = String(data.playerName || 'Jogador').slice(0, 20); p.roomId = room.id; room.members.add(socket.id);
    socket.join(`custom:${room.id}`);
    socket.emit('room-joined', roomSnapshot(room));
    io.to(`custom:${room.id}`).emit('room-update', roomSnapshot(room));
    broadcastRoomList();
  });

  socket.on('room-leave', () => leaveCustomRoom(socket));
  socket.on('room-start', () => {
    const p = players.get(socket.id), room = p && rooms.get(p.roomId);
    if (!room || room.hostId !== socket.id) return socket.emit('room-error', { message: 'Somente o líder pode iniciar a partida.' });
    if (room.status !== 'waiting') return;
    room.status = 'countdown';
    io.to(`custom:${room.id}`).emit('room-countdown', { seconds: 5, room: roomSnapshot(room) });
    room.countdown = setTimeout(() => { room.status = 'waiting'; startCustomRoom(room); }, 5000);
    broadcastRoomList();
  });
  socket.on('room-update-request', () => {
    const p = players.get(socket.id), room = p && rooms.get(p.roomId);
    if (room) socket.emit('room-update', roomSnapshot(room));
  });

  socket.on('movimento', data => {
    const p = players.get(socket.id);
    if (!p || !p.matchId || !data || typeof data !== 'object') return;
    const num = (v, fallback) => Number.isFinite(Number(v)) ? Number(v) : fallback;
    p.x = num(data.x, p.x); p.y = num(data.y, p.y); p.z = num(data.z, p.z);
    p.a = num(data.a ?? data.rotacao, p.a); p.al = data.al === 0 ? 0 : 1; p.dn = !!data.dn;
    p.nm = String(data.nm || p.nm).slice(0, 20);
    const match = matches.get(p.matchId);
    if (match) socket.to(match.room).emit('movimento-jogador', playerSnapshot(socket.id));
  });

  socket.on('disconnect', () => {
    waiting.delete(socket.id); leaveCustomRoom(socket, false); removeFromMatch(socket); players.delete(socket.id);
    if (queueTimer) scheduleQueueStart();
    console.log('Jogador saiu:', socket.id);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => console.log(`ZONA ROYALE ONLINE NA PORTA ${PORT}`));
