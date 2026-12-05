'use strict';

const http = require('http');
const WebSocket = require('ws');
const crypto = require('crypto');

const PORT = process.env.PORT || 10000;
const rooms = new Map();
const clients = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({ ok: true, service: 'Neon Frontier TD multiplayer', rooms: rooms.size }));
  }
  res.writeHead(404); res.end('Not found');
});

const wss = new WebSocket.Server({ server, perMessageDeflate: false, maxPayload: 2 * 1024 * 1024 });

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function roomInfo(room) {
  return { roomId: room.id, playerCount: room.players.size, status: room.status };
}
function broadcastRoomList() {
  const list = [...rooms.values()].map(roomInfo);
  for (const ws of wss.clients) if (ws.readyState === WebSocket.OPEN) send(ws, { type: 'room_list', rooms: list });
}
function broadcastRoomStatus(room) {
  const message = { type: 'room_status', playerCount: room.players.size, votes: room.votes, mode: room.mode };
  for (const ws of room.players) send(ws, message);
}
function leaveRoom(ws) {
  const client = clients.get(ws);
  if (!client || !client.roomId) return;
  const room = rooms.get(client.roomId);
  const oldId = client.roomId;
  client.roomId = null;
  client.role = null;
  if (!room) return;
  room.players.delete(ws);
  if (room.players.size === 0) {
    rooms.delete(oldId);
  } else {
    if (room.host === ws) room.host = [...room.players][0];
    const remaining = [...room.players][0];
    if (remaining) send(remaining, { type: 'player_left', playerCount: room.players.size, votes: room.votes, roomClosed: true });
    rooms.delete(oldId);
  }
  broadcastRoomList();
}
function fail(ws, message) { send(ws, { type: 'server_error', message }); }

wss.on('connection', (ws) => {
  clients.set(ws, { id: crypto.randomUUID(), roomId: null, role: null });
  send(ws, { type: 'connected' });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return fail(ws, 'Mensagem inválida.'); }
    const client = clients.get(ws);
    if (!client) return;

    if (msg.type === 'list_rooms') {
      send(ws, { type: 'room_list', rooms: [...rooms.values()].map(roomInfo) });
      return;
    }
    if (msg.type === 'create_room') {
      if (client.roomId) leaveRoom(ws);
      let id;
      do { id = Math.random().toString(36).slice(2, 8).toUpperCase(); } while (rooms.has(id));
      const room = { id, players: new Set([ws]), host: ws, votes: {}, mode: null, status: 'waiting', snapshot: null };
      rooms.set(id, room);
      client.roomId = id; client.role = 'host';
      send(ws, { type: 'room_created', roomId: id, role: 'host', playerId: client.id, playerCount: 1, votes: room.votes });
      broadcastRoomList();
      return;
    }
    if (msg.type === 'join_room') {
      const id = String(msg.roomId || '').toUpperCase();
      const room = rooms.get(id);
      if (!room) return fail(ws, 'Essa sala não existe mais. Atualize a lista.');
      if (room.players.size >= 2 || room.status === 'in_game') return fail(ws, 'Essa sala já está cheia.');
      if (client.roomId) leaveRoom(ws);
      room.players.add(ws);
      client.roomId = id; client.role = 'guest';
      send(ws, { type: 'joined_room', roomId: id, role: 'guest', playerId: client.id, playerCount: room.players.size, votes: room.votes, mode: room.mode, snapshot: room.snapshot });
      broadcastRoomStatus(room);
      broadcastRoomList();
      return;
    }
    if (msg.type === 'leave_room') { leaveRoom(ws); return; }

    const room = client.roomId && rooms.get(client.roomId);
    if (!room) return fail(ws, 'Entre em uma sala primeiro.');

    if (msg.type === 'vote_mode') {
      if (!['cadet', 'recruit', 'commander'].includes(msg.mode)) return fail(ws, 'Modo inválido.');
      room.votes[client.role] = msg.mode;
      for (const player of room.players) send(player, { type: 'mode_votes', playerCount: room.players.size, votes: room.votes });
      return;
    }
    if (msg.type === 'start_game') {
      if (client.role !== 'host') return fail(ws, 'Somente o Jogador 1 pode iniciar.');
      if (room.players.size !== 2) return fail(ws, 'Aguardando o segundo jogador.');
      if (!['cadet', 'recruit', 'commander'].includes(msg.mode) || room.votes.host !== msg.mode || room.votes.guest !== msg.mode) return fail(ws, 'Os dois jogadores precisam escolher o mesmo modo.');
      room.mode = msg.mode;
      room.status = 'in_game';
      for (const player of room.players) send(player, { type: 'game_started', mode: room.mode, snapshot: room.snapshot });
      broadcastRoomList();
      return;
    }
    if (msg.type === 'state_snapshot') {
      if (client.role !== 'host') return;
      room.snapshot = msg.snapshot;
      for (const player of room.players) if (player !== ws) send(player, { type: 'state_snapshot', snapshot: room.snapshot });
      return;
    }
    if (msg.type === 'action') {
      if (client.role !== 'guest') return;
      if (!['place_tower', 'upgrade_tower', 'sell_tower', 'start_wave', 'set_speed'].includes(msg.action)) return fail(ws, 'Ação não permitida.');
      if (room.host) send(room.host, { type: 'remote_action', action: msg.action, payload: msg.payload || {} });
      return;
    }
  });

  ws.on('close', () => { leaveRoom(ws); clients.delete(ws); });
  ws.on('error', () => { leaveRoom(ws); clients.delete(ws); });
});

server.listen(PORT, '0.0.0.0', () => console.log(`Neon Frontier multiplayer listening on ${PORT}`));
