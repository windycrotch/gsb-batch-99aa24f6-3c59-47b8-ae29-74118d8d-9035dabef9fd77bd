import { registerUser, connectSocket, sleep } from './lib.mjs';
import { io } from 'socket.io-client';

const u1 = await registerUser({ email: `probe1_${Date.now()}@test.local`, name: 'P1' });
const u2 = await registerUser({ email: `probe2_${Date.now()}@test.local`, name: 'P2' });

// Create socket 1 with listeners attached SYNCHRONOUSLY before connect.
const s1 = io('http://127.0.0.1:9000/chat', {
  path: '/socket.io',
  transports: ['websocket'],
  extraHeaders: { Cookie: u1.cookie },
  reconnection: false,
});
s1.onAny((ev, ...args) => console.log('[s1 onAny]', ev, JSON.stringify(args).slice(0, 200)));
s1.on('onlineUsers', (list) => console.log('[s1 onlineUsers]', JSON.stringify(list)));
await new Promise((res, rej) => { s1.on('connect', res); s1.on('connect_error', rej); setTimeout(() => rej(new Error('s1 connect timeout')), 10000); });
console.log('s1 connected', s1.id);
await sleep(500);

console.log('--- connecting s2 (should trigger broadcast) ---');
const s2 = await connectSocket(u2.cookie, { name: 's2', transports: ['websocket'] });
s2.on('onlineUsers', (list) => console.log('[s2 onlineUsers]', JSON.stringify(list)));
await sleep(1500);
console.log('done');
s1.close(); s2.close();
process.exit(0);
