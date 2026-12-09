// Smoke test: validate auth (signup -> cookie -> HTTP + Socket.IO) against a running server.
import { registerUser, createSocket, emitAck, sleep, BASE_URL } from './lib.mjs';

console.log('BASE_URL =', BASE_URL);
const u = await registerUser({ email: `smoke_${Date.now()}@test.local`, name: 'smoke' });
console.log('registered', u.id, u.email, 'cookie?', !!u.cookie);

const box = createSocket(u.cookie, { name: 'smoke', transports: ['websocket'] });
const lists = [];
box.socket.on('onlineUsers', (list) => lists.push(list));
const sock = await box.connected;
console.log('socket connected id=', sock.id);

await sleep(500);
console.log('onlineUsers events received:', lists.length);
console.log('latest list:', JSON.stringify(lists[lists.length - 1]));

// Join a valid-format but nonexistent room and send a message to observe the
// ack error path (validates event wiring + ack callback).
const roomId = '00000000-0000-0000-0000-000000000001';
sock.emit('joinRoom', roomId);
await sleep(200);

const ack = await emitAck(sock, 'sendMessage', {
  room_id: roomId,
  message_content: 'smoke',
  message_type: 'text',
  user_email: 'nobody@test.local',
});
console.log('sendMessage ack (expect error due to FK/room):', JSON.stringify(ack));

sock.close();
await sleep(500);
console.log('smoke done');
process.exit(0);
