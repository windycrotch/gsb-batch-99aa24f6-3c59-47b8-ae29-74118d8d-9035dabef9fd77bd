// End-to-end acceptance scenarios for SwiftChat concurrency fixes.
// Uses REAL socket.io-client connections (with session cookies) and REAL HTTP
// requests against a running server, plus direct Postgres assertions.
//
// Run: node scenarios.mjs          (one iteration, tag = timestamp)
//      RUN_TAG=xyz node scenarios.mjs
import {
  Suite, registerUser, createRoom, createSocket, connectSocket, emitAck, getHistory,
  getChatList, sleep, waitFor, assert,
} from './lib.mjs';
import { messageRows, roomLastMessage, countMessages, pgScalar } from './db.mjs';

const TAG = process.env.RUN_TAG || ('run' + Date.now().toString(36));
const created = []; // sockets to close at the end

async function setupRoomPair(label, { transports } = {}) {
  const suffix = `${TAG}_${label}_${Math.random().toString(36).slice(2, 8)}`;
  const A = await registerUser({ email: `a_${suffix}@test.local`, name: 'Alice' });
  const B = await registerUser({ email: `b_${suffix}@test.local`, name: 'Bob' });
  const roomId = await createRoom(A.cookie, B.email);
  // Create sockets and attach roster listeners BEFORE the handshake completes.
  const saBox = createSocket(A.cookie, { name: `A:${label}`, transports });
  const sbBox = createSocket(B.cookie, { name: `B:${label}`, transports });
  const sbRoster = [];
  sbBox.socket.on('onlineUsers', (list) => sbRoster.push(list));
  const sa = await saBox.connected;
  const sb = await sbBox.connected;
  created.push(sa, sb);
  sa.emit('joinRoom', roomId);
  sb.emit('joinRoom', roomId);
  sa.emit('joinRoom', 'notification');
  sb.emit('joinRoom', 'notification');
  await sleep(400); // let the server process the join events
  return { A, B, roomId, sa, sb, sbRoster, suffix };
}

function trackEvents(socket, event) {
  const events = [];
  const handler = (payload) => events.push({ at: Date.now(), payload });
  socket.on(event, handler);
  return {
    events,
    stop: () => socket.off(event, handler),
    waitFor: async (pred, ms = 5000) =>
      waitFor(() => events.some((e) => pred(e.payload)), { timeoutMs: ms, label: `${event} event` }),
  };
}

async function sendMsg(sock, { roomId, content, receiverEmail, type = 'text' }) {
  const resp = await emitAck(sock, 'sendMessage', {
    room_id: roomId,
    message_content: content,
    message_type: type,
    user_email: receiverEmail,
  });
  if (!resp || resp.status !== 'success') {
    throw new Error(`sendMessage rejected for "${content}": ${JSON.stringify(resp)}`);
  }
  return resp.message; // message id
}

export async function runScenarios(tag = TAG) {
  const suite = new Suite(`SwiftChat acceptance [${tag}]`);

  // ---------------------------------------------------------------- A1
  await suite.test('A1: A marks room read -> all non-A live messages readed + receipt broadcast (both protocols)', async () => {
    const { A, B, roomId, sa, sb } = await setupRoomPair('A1');

    const bIds = [];
    for (let i = 1; i <= 3; i++) {
      bIds.push(await sendMsg(sb, { roomId, content: `A1-B-${i}-${tag}`, receiverEmail: A.email }));
    }
    const aIds = [];
    for (let i = 1; i <= 2; i++) {
      aIds.push(await sendMsg(sa, { roomId, content: `A1-A-${i}-${tag}`, receiverEmail: B.email }));
    }

    await waitFor(async () => (await getHistory(B.cookie, roomId)).length === 5, { label: '5 messages in history' });

    // Attach BOTH protocol listeners before the read.
    const directReceipts = trackEvents(sb, 'read_message');
    const legacyReceipts = trackEvents(sb, roomId);
    try {
      const ack = await emitAck(sa, 'readMessage', { room_id: roomId });
      assert(ack && ack.status === 'success', `readMessage ack success, got ${JSON.stringify(ack)}`);

      await directReceipts.waitFor((p) => p && p.room_id === roomId, 5000);
      await legacyReceipts.waitFor((p) => p && p.action === 'read_message' && p.data?.room_id === roomId, 5000);
      await sleep(300);

      const hist = await getHistory(B.cookie, roomId);
      const byId = new Map(hist.map((m) => [m.message_id, m]));
      for (const id of bIds) {
        const m = byId.get(id);
        assert(m, `B message ${id} present in history`);
        assert(m.message_read_status === 'readed',
          `B's message ${id} should be readed after A reads, got ${m.message_read_status}`);
      }
      for (const id of aIds) {
        const m = byId.get(id);
        assert(m, `A message ${id} present in history`);
        assert(m.message_read_status === 'unread',
          `A's own message ${id} must stay unread (reader excludes own sender), got ${m.message_read_status}`);
      }

      // DB-level cross-check.
      const rows = await messageRows(roomId);
      const bRows = rows.filter((r) => r.sender_id === B.id && !r.is_deleted);
      assert(bRows.length === 3 && bRows.every((r) => r.message_read_status === 'readed'),
        'DB: all 3 of B live messages readed');
      const aRows = rows.filter((r) => r.sender_id === A.id && !r.is_deleted);
      assert(aRows.length === 2 && aRows.every((r) => r.message_read_status === 'unread'),
        'DB: A own messages remain unread');

      const direct = directReceipts.events.find((e) => e.payload?.room_id === roomId);
      assert(direct && direct.payload.read_by === A.email,
        `canonical receipt should carry read_by=${A.email}, got ${JSON.stringify(direct?.payload)}`);
      const legacy = legacyReceipts.events.find((e) => e.payload?.action === 'read_message');
      assert(legacy, 'legacy room-id envelope read_message receipt received');
    } finally {
      directReceipts.stop();
      legacyReceipts.stop();
    }
  });

  // ---------------------------------------------------------------- A2
  await suite.test('A2: deleted message keeps empty content + deletedAt marker and is never rewritten by read', async () => {
    const { A, B, roomId, sa, sb } = await setupRoomPair('A2');

    const d1 = await sendMsg(sb, { roomId, content: `A2-delete-me-${tag}`, receiverEmail: A.email });
    const live = await sendMsg(sb, { roomId, content: `A2-live-${tag}`, receiverEmail: A.email });
    const d3 = await sendMsg(sb, { roomId, content: `A2-explicit-deleted-${tag}`, receiverEmail: A.email });
    await waitFor(async () => (await getHistory(A.cookie, roomId)).length === 3, { label: '3 messages' });

    // Delete d1 and d3 through the real socket event.
    for (const id of [d1, d3]) {
      const ack = await emitAck(sb, 'deleteMessage', { message_id: id, room_id: roomId, user_email: B.email });
      assert(ack && ack.status === 'success', `deleteMessage ack: ${JSON.stringify(ack)}`);
    }
    await sleep(500);

    let hist = await getHistory(A.cookie, roomId);
    let byId = new Map(hist.map((m) => [m.message_id, m]));
    for (const id of [d1, d3]) {
      const m = byId.get(id);
      assert(m, `deleted message ${id} still returned by history (soft delete)`);
      assert(m.message_content === '', `deleted message ${id} content must be empty, got "${m.message_content}"`);
      assert(m.deletedAt != null, `deleted message ${id} must retain deletedAt marker, got ${m.deletedAt}`);
      assert(m.message_read_status === 'unread',
        `deleted message ${id} must start unread, got ${m.message_read_status}`);
    }
    assert(byId.get(live).message_content === `A2-live-${tag}`, 'live message content intact');

    // Room-wide read by A: must NOT touch deleted rows, must mark the live B message.
    const ackRead = await emitAck(sa, 'readMessage', { room_id: roomId });
    assert(ackRead?.status === 'success', 'room read ack');
    await sleep(300);

    hist = await getHistory(A.cookie, roomId);
    byId = new Map(hist.map((m) => [m.message_id, m]));
    for (const id of [d1, d3]) {
      const m = byId.get(id);
      assert(m.message_content === '', `deleted ${id} content still empty after read`);
      assert(m.deletedAt != null, `deleted ${id} marker retained after read`);
      assert(m.message_read_status === 'unread',
        `H1 REGRESSION: deleted message ${id} read status rewritten to ${m.message_read_status}`);
    }
    assert(byId.get(live).message_read_status === 'readed', 'live message marked readed');

    // Explicit message_id read targeting an already-deleted message: also a no-op on state.
    const ackExplicit = await emitAck(sa, 'readMessage', { room_id: roomId, message_id: d1 });
    assert(ackExplicit?.status === 'success', 'explicit read ack (filter makes it a no-op)');
    await sleep(200);
    const rows = await messageRows(roomId);
    const d1Row = rows.find((r) => r.message_id === d1);
    assert(d1Row.is_deleted === true, 'DB d1 is soft-deleted');
    assert(d1Row.message_read_status === 'unread',
      `explicit read must not rewrite deleted d1, DB status=${d1Row.message_read_status}`);

    // Chat-list must also mask the deleted last-message content.
    const chatList = await getChatList(A.cookie);
    const entry = chatList.find((c) => c.room_id === roomId);
    assert(entry, 'room present in chat list');
    assert(entry.last_message_content === '', `chat-list must mask deleted last content, got "${entry.last_message_content}"`);
    assert(entry.message_deleted_at != null, 'chat-list carries deletion marker');
  });

  // ---------------------------------------------------------------- A3
  await suite.test('A3: same email on 3 connections appears once; removal only after last disconnect + broadcast', async () => {
    const suffix = `${TAG}_A3_${Math.random().toString(36).slice(2, 8)}`;
    const M = await registerUser({ email: `multi_${suffix}@test.local`, name: 'Multi' });
    const Mon = await registerUser({ email: `mon_${suffix}@test.local`, name: 'Monitor' });
    const monBox = createSocket(Mon.cookie, { name: 'monitor', transports: ['websocket'] });
    const lists = [];
    monBox.socket.on('onlineUsers', (list) => lists.push({ at: Date.now(), list }));
    const mon = await monBox.connected;
    created.push(mon);
    await sleep(300);

    const conns = [];
    for (let i = 0; i < 3; i++) {
      const s = await connectSocket(M.cookie, { name: `multi-device-${i}` });
      conns.push(s);
      created.push(s);
      await sleep(150);
    }
    await waitFor(() => {
      const latest = lists[lists.length - 1]?.list || [];
      return latest.some((e) => e === M.email);
    }, { label: 'M appears in roster' });

    const latestWhile3 = lists[lists.length - 1].list;
    const countM = latestWhile3.filter((e) => e === M.email).length;
    assert(countM === 1, `email must appear exactly once with 3 connections, count=${countM}, list=${JSON.stringify(latestWhile3)}`);
    assert(new Set(latestWhile3).size === latestWhile3.length, 'roster has no duplicates');

    // Close two devices; M must remain in every subsequent roster.
    conns[0].close();
    conns[1].close();
    await sleep(800);
    const afterTwo = lists[lists.length - 1].list;
    assert(afterTwo.includes(M.email), `M must stay online while one connection remains: ${JSON.stringify(afterTwo)}`);
    assert(afterTwo.filter((e) => e === M.email).length === 1, 'still exactly one entry');

    // Close the last device; expect a broadcast whose roster no longer contains M.
    conns[2].close();
    await waitFor(() => {
      const last = lists[lists.length - 1]?.list || [];
      return !last.includes(M.email);
    }, { timeoutMs: 6000, label: 'M removed after last disconnect' });
    const removalList = lists[lists.length - 1].list;
    assert(!removalList.includes(M.email), 'last roster must exclude M');
    assert(new Set(removalList).size === removalList.length, 'removal roster has no duplicates');
    const removalEventSeen = lists.some((l) => l.list && !l.list.includes(M.email) && l.at > lists[0].at);
    assert(removalEventSeen, 'a removal broadcast was observed by the monitor');
  });

  // ---------------------------------------------------------------- A6
  await suite.test('A6: failed send (bad enum + missing room) rolls back: no residue, room last message valid', async () => {
    const { A, B, roomId, sa, sb } = await setupRoomPair('A6');

    const baseId = await sendMsg(sb, { roomId, content: `A6-base-${tag}`, receiverEmail: A.email });
    await waitFor(async () => (await getHistory(A.cookie, roomId)).length === 1, { label: 'base message' });

    // Failure injection 1: invalid message_type -> enum insert fails -> tx rollback.
    const badAck = await emitAck(sb, 'sendMessage', {
      room_id: roomId,
      message_content: `A6-bogus-enum-${tag}`,
      message_type: 'not_a_real_type',
      user_email: A.email,
    });
    assert(badAck && badAck.status === 'error', `invalid enum send must ack error, got ${JSON.stringify(badAck)}`);
    await sleep(300);

    // Failure injection 2: nonexistent room -> FK violation -> rollback.
    const ghostRoom = '11111111-2222-3333-4444-555555555555';
    const ghostAck = await emitAck(sb, 'sendMessage', {
      room_id: ghostRoom,
      message_content: `A6-ghost-${tag}`,
      message_type: 'text',
      user_email: A.email,
    });
    assert(ghostAck && ghostAck.status === 'error', `ghost room send must ack error, got ${JSON.stringify(ghostAck)}`);
    await sleep(300);

    // No residue anywhere.
    const bogusCount = Number(pgScalar(`SELECT count(*) FROM "MESSAGE" WHERE message_content LIKE 'A6-bogus-enum-${tag}%'`));
    assert(bogusCount === 0, `bogus-enum message must not persist, count=${bogusCount}`);
    const ghostCount = await countMessages(ghostRoom);
    assert(ghostCount === 0, `ghost room must have no messages, count=${ghostCount}`);

    // Room last message still points at the real base message.
    const rm = await roomLastMessage(roomId);
    assert(rm.last_message_id === baseId, `ROOM.last_message_id=${rm.last_message_id} should equal base ${baseId}`);
    assert(rm.existing_message_id === baseId, 'last_message_id must reference an existing MESSAGE row');

    const hist = await getHistory(A.cookie, roomId);
    assert(hist.length === 1 && hist[0].message_id === baseId, 'history contains only the base message');

    // Chat-list reflects the same last message.
    const chatList = await getChatList(A.cookie);
    const entry = chatList.find((c) => c.room_id === roomId);
    assert(entry && entry.last_message_id === baseId, 'chat-list last_message_id matches the valid base message');
    assert(entry.last_message_content === `A6-base-${tag}`, 'chat-list last content is the base message');
  });

  // ---------------------------------------------------------------- A7
  await suite.test('A7: 50 concurrent sends to one room -> count, last message and read state self-consistent', async () => {
    const { A, B, roomId, sa, sb } = await setupRoomPair('A7', { transports: ['websocket'] });

    const N = 50;
    const contents = Array.from({ length: N }, (_, i) => `A7-conc-${String(i).padStart(3, '0')}-${tag}`);
    const t0 = Date.now();
    const acks = await Promise.all(
      contents.map((content, i) =>
        emitAck(sb, 'sendMessage', {
          room_id: roomId,
          message_content: content,
          message_type: 'text',
          user_email: A.email,
        }, { timeoutMs: 30000 }).then((resp) => ({ i, resp })).catch((err) => ({ i, error: err.message }))
      )
    );
    const elapsed = Date.now() - t0;
    const failed = acks.filter((a) => a.error || !a.resp || a.resp.status !== 'success');
    assert(failed.length === 0, `all 50 concurrent sends succeed; failures: ${JSON.stringify(failed.slice(0, 3))}`);
    const ids = acks.map((a) => a.resp.message);
    assert(new Set(ids).size === N, '50 distinct message ids returned');
    console.log(`        (50 concurrent sends completed in ${elapsed}ms)`);

    await waitFor(async () => (await getHistory(A.cookie, roomId)).length === N, { timeoutMs: 15000, label: 'history reaches 50' });

    const hist = await getHistory(A.cookie, roomId);
    assert(hist.length === N, `history length must be 50, got ${hist.length}`);
    const histContents = new Set(hist.map((m) => m.message_content));
    for (const c of contents) assert(histContents.has(c), `missing content ${c}`);

    const dbRows = await messageRows(roomId);
    assert(dbRows.length === N, `DB message count ${dbRows.length} == 50`);

    const rm = await roomLastMessage(roomId);
    assert(rm.existing_message_id != null, 'ROOM.last_message_id references an existing message');
    assert(ids.includes(rm.last_message_id), `last_message_id ${rm.last_message_id} is one of the 50 sent ids`);

    const chatList = await getChatList(A.cookie);
    const entry = chatList.find((c) => c.room_id === roomId);
    assert(entry, 'room in chat list');
    assert(entry.last_message_id === rm.last_message_id, 'chat-list last id equals ROOM.last_message_id');
    assert(contents.includes(entry.last_message_content), 'chat-list last content is one of the 50 messages');

    // Read self-consistency: A marks the room read -> every B-sent live message readed.
    const readAck = await emitAck(sa, 'readMessage', { room_id: roomId });
    assert(readAck?.status === 'success', 'A read ack');
    await waitFor(async () => {
      const rows = await messageRows(roomId);
      return rows.length === N && rows.every((r) => r.message_read_status === 'readed');
    }, { timeoutMs: 8000, label: 'all 50 readed in DB' });

    const histAfterRead = await getHistory(B.cookie, roomId);
    assert(histAfterRead.length === N && histAfterRead.every((m) => m.message_read_status === 'readed'),
      'HTTP history shows all 50 as readed');
  });

  // ---------------------------------------------------------------- A8
  await suite.test('A8: baseline single connection/message read+delete+online behaves correctly', async () => {
    const suffix = `${TAG}_A8_${Math.random().toString(36).slice(2, 8)}`;
    const A = await registerUser({ email: `a8a_${suffix}@test.local`, name: 'A8A' });
    const B = await registerUser({ email: `a8b_${suffix}@test.local`, name: 'A8B' });
    const roomId = await createRoom(A.cookie, B.email);
    const saBox = createSocket(A.cookie, { name: 'A8-A' });
    const sbBox = createSocket(B.cookie, { name: 'A8-B' });
    let onlineList = null;
    sbBox.socket.on('onlineUsers', (list) => { onlineList = list; });
    const sa = await saBox.connected;
    const sb = await sbBox.connected;
    created.push(sa, sb);
    sa.emit('joinRoom', roomId);
    sb.emit('joinRoom', roomId);
    await sleep(500);

    assert((onlineList || []).includes(A.email), `A appears in online list: ${JSON.stringify(onlineList)}`);
    assert((onlineList || []).includes(B.email), `B appears in online list: ${JSON.stringify(onlineList)}`);

    const mid = await sendMsg(sb, { roomId, content: `A8-single-${tag}`, receiverEmail: A.email });
    await waitFor(async () => (await getHistory(A.cookie, roomId)).length === 1, { label: 'single message' });
    await emitAck(sa, 'readMessage', { room_id: roomId });
    await sleep(200);
    let hist = await getHistory(A.cookie, roomId);
    assert(hist[0].message_read_status === 'readed', 'single message read after A marks room');

    await emitAck(sb, 'deleteMessage', { message_id: mid, room_id: roomId, user_email: B.email });
    await sleep(400);
    hist = await getHistory(A.cookie, roomId);
    assert(hist.length === 1 && hist[0].message_id === mid, 'deleted message still returned with marker');
    assert(hist[0].message_content === '' && hist[0].deletedAt != null, 'empty content + deletion marker');

    sa.close();
    await waitFor(() => {
      const last = onlineList || [];
      return !last.includes(A.email);
    }, { timeoutMs: 6000, label: 'A removed after close' });
    assert((onlineList || []).includes(B.email), 'B remains online');
  });

  // Cleanup sockets.
  for (const s of created) {
    try { s.close(); } catch { /* already closed */ }
  }
  await sleep(300);

  const result = suite.summary();
  return result;
}

// Standalone execution.
import { pathToFileURL } from 'node:url';
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  runScenarios().then((r) => {
    process.exit(r.passed === r.total ? 0 : 1);
  }).catch((e) => {
    console.error('scenario runner fatal:', e);
    process.exit(2);
  });
}
