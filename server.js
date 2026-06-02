// Simple WebSocket server compatible with the Flutter chat client.
// Usage:
//   npm install ws
//   node server.js

const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: 3000 });

// Map of ws -> { id, name }
const users = new Map();

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

wss.on('connection', (ws) => {
  const id = Date.now().toString(36) + Math.random().toString(36).slice(2,8);
  users.set(ws, { id, name: 'Anon' });

  // Send current users to everyone
  broadcast({ type: 'users', payload: Array.from(users.values()) });

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw);
    } catch (e) {
      return;
    }

    const type = data.type;

    if (type === 'join') {
      const name = data.name || 'Anon';
      users.set(ws, { id, name });
      broadcast({ type: 'user_join', payload: { id, name } });
      broadcast({ type: 'users', payload: Array.from(users.values()) });
    }

    if (type === 'message') {
      // Expect payload to be a message object {id, sender, text, timestamp}
      const payload = data.payload || data;
      broadcast({ type: 'message', payload: payload });
    }

    if (type === 'typing') {
      const name = data.name || (users.get(ws) && users.get(ws).name) || 'Anon';
      const isTyping = !!data.typing;
      broadcast({ type: 'typing', name: name, typing: isTyping });
    }
  });

  ws.on('close', () => {
    const u = users.get(ws);
    users.delete(ws);
    if (u) {
      broadcast({ type: 'user_leave', payload: { id: u.id } });
      broadcast({ type: 'users', payload: Array.from(users.values()) });
    }
  });
});

console.log('WebSocket server running on ws://0.0.0.0:3000');
