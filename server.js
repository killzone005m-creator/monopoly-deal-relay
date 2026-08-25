// Minimal WebSocket relay server for Monopoly Deal online multiplayer.
//
// This does NOT run any game logic. It just relays messages between one
// "host" tab (the player who clicked Create Room) and up to 3 "guest" tabs
// (players who join with the room code). The game logic lives entirely in
// the browser — this server is only a switchboard.
//
// Protocol (matches Monopoly_Deal.html exactly):
//   Host -> Server:   { action: 'createRoom', roomCode }
//   Guest -> Server:  { action: 'joinRoom', roomCode }
//   Server -> Guest:  { action: 'joinAccepted' }  or  { action: 'joinRejected', reason }
//   Server -> Host:   { action: 'guestConnected', guestId }
//   Host -> Server:   { action: 'msg', guestId, data }   -> forwarded to that guest as { action: 'hostMsg', data }
//   Guest -> Server:  { action: 'msg', data }             -> forwarded to host as { action: 'guestMsg', guestId, data }
//   On guest disconnect -> Server -> Host: { action: 'guestDisconnected', guestId }
//   On host disconnect  -> Server -> each Guest: { action: 'hostDisconnected' }

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

// roomCode -> { hostWs, guests: Map<guestId, ws> }
const rooms = new Map();

let nextGuestId = 1;

const server = http.createServer((req, res) => {
  // Simple health check so the hosting platform sees the service is alive.
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Monopoly Deal relay server is running.\n');
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  // Per-connection state, filled in once we know if it's a host or a guest.
  ws._role = null;      // 'host' | 'guest'
  ws._roomCode = null;
  ws._guestId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }

    if (msg.action === 'createRoom') {
      const roomCode = String(msg.roomCode || '').toUpperCase();
      if (!roomCode) return;
      rooms.set(roomCode, { hostWs: ws, guests: new Map() });
      ws._role = 'host';
      ws._roomCode = roomCode;
      return;
    }

    if (msg.action === 'joinRoom') {
      const roomCode = String(msg.roomCode || '').toUpperCase();
      const room = rooms.get(roomCode);
      if (!room || room.hostWs.readyState !== ws.OPEN) {
        ws.send(JSON.stringify({ action: 'joinRejected', reason: 'Room not found. Check the code and try again.' }));
        return;
      }
      const guestId = String(nextGuestId++);
      room.guests.set(guestId, ws);
      ws._role = 'guest';
      ws._roomCode = roomCode;
      ws._guestId = guestId;

      ws.send(JSON.stringify({ action: 'joinAccepted' }));
      room.hostWs.send(JSON.stringify({ action: 'guestConnected', guestId }));
      return;
    }

    if (msg.action === 'msg') {
      const room = rooms.get(ws._roomCode);
      if (!room) return;

      if (ws._role === 'host') {
        const guestWs = room.guests.get(String(msg.guestId));
        if (guestWs && guestWs.readyState === ws.OPEN) {
          guestWs.send(JSON.stringify({ action: 'hostMsg', data: msg.data }));
        }
      } else if (ws._role === 'guest') {
        if (room.hostWs && room.hostWs.readyState === ws.OPEN) {
          room.hostWs.send(JSON.stringify({ action: 'guestMsg', guestId: ws._guestId, data: msg.data }));
        }
      }
      return;
    }
  });

  ws.on('close', () => {
    const room = rooms.get(ws._roomCode);
    if (!room) return;

    if (ws._role === 'host') {
      // Tell every connected guest the host is gone, then tear the room down.
      room.guests.forEach((guestWs) => {
        if (guestWs.readyState === ws.OPEN) {
          guestWs.send(JSON.stringify({ action: 'hostDisconnected' }));
        }
      });
      rooms.delete(ws._roomCode);
    } else if (ws._role === 'guest') {
      room.guests.delete(ws._guestId);
      if (room.hostWs && room.hostWs.readyState === ws.OPEN) {
        room.hostWs.send(JSON.stringify({ action: 'guestDisconnected', guestId: ws._guestId }));
      }
    }
  });
});

server.listen(PORT, () => {
  console.log(`Monopoly Deal relay server listening on port ${PORT}`);
});
