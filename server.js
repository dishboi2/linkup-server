const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Chat relay running.');
});

const wss = new WebSocketServer({ server });

// rooms: { roomCode: { [peerId]: ws } }
const rooms = {};

function broadcast(room, senderId, data) {
  const peers = rooms[room];
  if (!peers) return;
  const msg = JSON.stringify(data);
  for (const [id, ws] of Object.entries(peers)) {
    if (id !== senderId && ws.readyState === 1) {
      ws.send(msg);
    }
  }
}

function sendTo(room, targetId, data) {
  const peers = rooms[room];
  if (!peers || !peers[targetId]) return;
  peers[targetId].send(JSON.stringify(data));
}

wss.on('connection', (ws) => {
  let currentRoom = null;
  let peerId = null;
  let nickname = 'Anonymous';

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join') {
      currentRoom = msg.room;
      peerId = msg.peerId;
      nickname = msg.nickname || 'Anonymous';

      if (!rooms[currentRoom]) rooms[currentRoom] = {};
      rooms[currentRoom][peerId] = ws;

      // Tell existing peers about new joiner
      broadcast(currentRoom, peerId, {
        type: 'peer-joined',
        peerId,
        nickname,
        peerCount: Object.keys(rooms[currentRoom]).length
      });

      // Tell new joiner about existing peers
      const existingPeers = Object.keys(rooms[currentRoom]).filter(id => id !== peerId);
      ws.send(JSON.stringify({
        type: 'room-info',
        peers: existingPeers,
        peerCount: Object.keys(rooms[currentRoom]).length
      }));
    }

    else if (msg.type === 'chat') {
      broadcast(currentRoom, peerId, {
        type: 'chat',
        from: nickname,
        text: msg.text,
        time: new Date().toISOString()
      });
    }

    // WebRTC signaling passthrough
    else if (msg.type === 'offer' || msg.type === 'answer' || msg.type === 'ice-candidate') {
      sendTo(currentRoom, msg.target, { ...msg, from: peerId });
    }
  });

  ws.on('close', () => {
    if (currentRoom && peerId && rooms[currentRoom]) {
      delete rooms[currentRoom][peerId];
      if (Object.keys(rooms[currentRoom]).length === 0) {
        delete rooms[currentRoom];
      } else {
        broadcast(currentRoom, peerId, {
          type: 'peer-left',
          peerId,
          nickname,
          peerCount: rooms[currentRoom] ? Object.keys(rooms[currentRoom]).length : 0
        });
      }
    }
  });
});

server.listen(PORT, () => {
  console.log(`Relay server running on port ${PORT}`);
});
