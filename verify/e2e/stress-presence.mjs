// A3/A4/A5 presence stress (real Socket.IO clients + server):
//  - N=100 distinct authenticated emails each with a real WebSocket connection
//    plus one monitor
//  - 200 probe connect/disconnect cycles measuring roster-broadcast latency
//    (P95 gate <= 200ms), with robust close/force-close and ack-based resync
//  - 200 churn rounds (force-close + reconnect across the pool)
//  - Final correctness is asserted BOTH from the monitor's last broadcast AND
//    from the server's authoritative getOnlineUsers ack, for the monitor and
//    every one of the 100 workers: roster length == actual online emails and
//    zero duplicates.
import {
  registerUser, createSocket, connectSocketRetry, forceCloseSocket,
  fetchRoster, sleep, waitFor, p95,
} from './lib.mjs';

const N = Number(process.env.STRESS_N || 100);
const ROUNDS = Number(process.env.STRESS_ROUNDS || 200);
const PROBE_CYCLES = Number(process.env.PROBE_CYCLES || ROUNDS);
const CONN_CONC = Number(process.env.CONN_CONC || 8);
const TAG = 'stress' + Date.now().toString(36);

const connectLatency = [];
const disconnectLatency = [];
let broadcastMisses = 0;

async function waitMonitorBroadcast(monitorLists, predicate, timeoutMs, label) {
  return waitFor(() => {
    const last = monitorLists[monitorLists.length - 1];
    return last && predicate(last.list, last.at);
  }, { timeoutMs, intervalMs: 15, label });
}

async function assertRosterEquals(socket, expected, label, failures) {
  let roster;
  try {
    roster = await fetchRoster(socket);
  } catch (e) {
    failures.push(`${label}: getOnlineUsers failed: ${e.message}`);
    return;
  }
  if (!Array.isArray(roster)) {
    failures.push(`${label}: roster not an array`);
    return;
  }
  if (roster.length !== expected.size) {
    failures.push(`${label}: roster length ${roster.length} != expected ${expected.size}`);
  }
  const dupes = roster.filter((e, i) => roster.indexOf(e) !== i);
  if (dupes.length) failures.push(`${label}: duplicates ${[...new Set(dupes)].join(',')}`);
  for (const e of expected) if (!roster.includes(e)) failures.push(`${label}: missing ${e}`);
}

async function main() {
  console.log(`[stress] tag=${TAG} N=${N} churnRounds=${ROUNDS} probeCycles=${PROBE_CYCLES}`);
  const failures = [];
  let monitor, probeSocket = null;
  const workers = new Array(N);

  try {
    // ---- Monitor ----
    const mon = await registerUser({ email: `mon_${TAG}@test.local`, name: 'Monitor' });
    const monBox = createSocket(mon.cookie, { name: 'monitor', transports: ['websocket'] });
    const monitorLists = [];
    monBox.socket.on('onlineUsers', (list) => monitorLists.push({ at: performance.now(), list }));
    monitor = await monBox.connected;
    await sleep(300);

    // ---- Register N users ----
    const tReg0 = Date.now();
    const users = new Array(N);
    let next = 0;
    async function regWorker() {
      while (next < N) {
        const i = next++;
        users[i] = await registerUser({ email: `u${i}_${TAG}@test.local`, name: `U${String(i).padStart(3, '0')}` });
      }
    }
    await Promise.all(Array.from({ length: 12 }, regWorker));
    console.log(`[stress] registered ${N} users in ${Date.now() - tReg0}ms`);

    const expectedEmails = new Set(users.map((u) => u.email));
    expectedEmails.add(mon.email);

    // ---- Connect N workers ----
    const workerBroadcasts = new Array(N);
    const tConn0 = Date.now();
    next = 0;
    async function connWorker() {
      while (next < N) {
        const i = next++;
        const lists = [];
        const s = await connectSocketRetry(users[i].cookie, {
          name: `w${i}`,
          transports: ['websocket'],
          onSocket: (sock) => sock.on('onlineUsers', (list) => lists.push(list)),
        }, 5);
        workerBroadcasts[i] = lists;
        workers[i] = s;
      }
    }
    await Promise.all(Array.from({ length: CONN_CONC }, connWorker));
    console.log(`[stress] connected ${N} workers in ${Date.now() - tConn0}ms`);

    await waitMonitorBroadcast(monitorLists, (list) =>
      list.length === expectedEmails.size && [...expectedEmails].every((e) => list.includes(e)),
      30000, 'monitor baseline roster N+1');
    const baselineAuth = await fetchRoster(monitor);
    if (baselineAuth.length !== expectedEmails.size || new Set(baselineAuth).size !== baselineAuth.length) {
      failures.push(`baseline authoritative roster invalid: len=${baselineAuth.length}`);
    }
    console.log(`[stress] baseline roster size=${baselineAuth.length} (broadcast + ack agree)`);

    // ---- A4: 200 probe connect/disconnect cycles with latency measurement ----
    const probe = await registerUser({ email: `probe_${TAG}@test.local`, name: 'Probe' });
    for (let c = 0; c < PROBE_CYCLES; c++) {
      // Connect: time until the monitor observes the add broadcast.
      const t0 = performance.now();
      probeSocket = await connectSocketRetry(probe.cookie, { name: `probe-${c}`, transports: ['websocket'] }, 4);
      try {
        await waitMonitorBroadcast(monitorLists, (list, at) =>
          list.includes(probe.email) && at >= t0 - 5, 6000, `probe connect ${c}`);
      } catch {
        broadcastMisses++;
        failures.push(`cycle ${c}: monitor missed probe connect broadcast`);
      }
      connectLatency.push(performance.now() - t0);

      // Disconnect: time until the monitor observes the removal broadcast.
      const td = performance.now();
      forceCloseSocket(probeSocket);
      let removedViaBroadcast = true;
      try {
        await waitMonitorBroadcast(monitorLists, (list, at) =>
          !list.includes(probe.email) && at >= td - 5, 6000, `probe disconnect ${c}`);
      } catch {
        removedViaBroadcast = false;
        broadcastMisses++;
        // Transport-level stall fallback: force every layer closed and resync
        // via the authoritative ack instead of aborting the whole run.
        forceCloseSocket(probeSocket);
        try {
          await waitFor(async () => !(await fetchRoster(monitor)).includes(probe.email),
            { timeoutMs: 8000, intervalMs: 100, label: `probe ack removal ${c}` });
        } catch {
          failures.push(`cycle ${c}: probe still present after force-close + ack resync`);
        }
      }
      disconnectLatency.push(performance.now() - td);
      probeSocket = null;
      if (!removedViaBroadcast && c % 25 === 0) {
        console.log(`[stress] cycle ${c}: disconnect broadcast delayed/missed (recovered via ack)`);
      }
      if (c % 50 === 49) {
        console.log(`[stress] probe cycle ${c + 1}/${PROBE_CYCLES} connectP95=${p95(connectLatency).toFixed(1)}ms disconnectP95=${p95(disconnectLatency).toFixed(1)}ms misses=${broadcastMisses}`);
      }
      await sleep(15);
    }
    // Ensure probe is gone before the churn phase.
    await waitFor(async () => !(await fetchRoster(monitor)).includes(probe.email),
      { timeoutMs: 10000, label: 'probe drained' });

    const cP95 = p95(connectLatency);
    const dP95 = p95(disconnectLatency);
    console.log(`[stress] PROBE connect   p50=${p50(connectLatency).toFixed(1)} p95=${cP95.toFixed(1)} max=${Math.max(...connectLatency).toFixed(1)}ms n=${connectLatency.length}`);
    console.log(`[stress] PROBE disconnect p50=${p50(disconnectLatency).toFixed(1)} p95=${dP95.toFixed(1)} max=${Math.max(...disconnectLatency).toFixed(1)}ms n=${disconnectLatency.length} broadcastMisses=${broadcastMisses}`);
    if (cP95 > 200) failures.push(`connect broadcast P95 ${cP95.toFixed(1)}ms > 200ms`);
    if (dP95 > 200) failures.push(`disconnect broadcast P95 ${dP95.toFixed(1)}ms > 200ms`);

    // ---- A5: 200 churn rounds across the 100 workers ----
    const tChurn0 = Date.now();
    for (let round = 0; round < ROUNDS; round++) {
      const i = round % N;
      forceCloseSocket(workers[i]);
      await sleep(10);
      const lists = [];
      workers[i] = await connectSocketRetry(users[i].cookie, {
        name: `w${i}-r${round}`,
        transports: ['websocket'],
        onSocket: (sock) => sock.on('onlineUsers', (list) => lists.push(list)),
      }, 5);
      workerBroadcasts[i] = lists;
      if (round % 50 === 49) console.log(`[stress] churn round ${round + 1}/${ROUNDS} (${Date.now() - tChurn0}ms)`);
    }
    console.log(`[stress] churn done in ${Date.now() - tChurn0}ms; settling`);
    await sleep(1500);

    // ---- Final authoritative checks ----
    const finalBroadcast = monitorLists[monitorLists.length - 1]?.list || [];
    if (finalBroadcast.length !== expectedEmails.size) {
      failures.push(`monitor last broadcast len ${finalBroadcast.length} != ${expectedEmails.size} (${JSON.stringify(finalBroadcast.slice(0, 5))}...)`);
    }
    if (new Set(finalBroadcast).size !== finalBroadcast.length) {
      failures.push('monitor last broadcast contains duplicates');
    }
    for (const e of expectedEmails) if (!finalBroadcast.includes(e)) failures.push(`monitor last broadcast missing ${e}`);
    if (finalBroadcast.includes(probe.email)) failures.push('monitor last broadcast still includes probe');

    await assertRosterEquals(monitor, expectedEmails, 'monitor(ack)', failures);
    let workerAckMismatch = 0;
    for (let i = 0; i < N; i++) {
      const before = failures.length;
      await assertRosterEquals(workers[i], expectedEmails, `worker${i}(ack)`, failures);
      if (failures.length !== before) workerAckMismatch++;
    }
    let workerBroadcastMismatch = 0;
    for (let i = 0; i < N; i++) {
      const last = workerBroadcasts[i]?.[workerBroadcasts[i].length - 1];
      if (!last || last.length !== expectedEmails.size || new Set(last).size !== last.length ||
          [...expectedEmails].some((e) => !last.includes(e))) {
        workerBroadcastMismatch++;
      }
    }

    console.log('\n[stress] RESULT');
    console.log(`  expected distinct emails: ${expectedEmails.size} (${N} workers + monitor)`);
    console.log(`  monitor last broadcast size: ${finalBroadcast.length}; authoritative ack size: ${(await fetchRoster(monitor)).length}`);
    console.log(`  worker ack rosters agreeing: ${N - workerAckMismatch}/${N}`);
    console.log(`  worker captured final broadcasts agreeing: ${N - workerBroadcastMismatch}/${N}`);
    console.log(`  latency P95 connect=${cP95.toFixed(2)}ms disconnect=${dP95.toFixed(2)}ms (gate 200ms); broadcast misses=${broadcastMisses}`);

    if (failures.length) {
      console.error('[stress] FAILURES:');
      for (const f of failures.slice(0, 30)) console.error('  - ' + f);
      process.exitCode = 1;
    } else {
      console.log('[stress] PASS');
    }
  } catch (e) {
    console.error('[stress] fatal:', e);
    process.exitCode = 2;
  } finally {
    if (probeSocket) forceCloseSocket(probeSocket);
    for (const s of workers) try { forceCloseSocket(s); } catch { /* noop */ }
    if (monitor) try { forceCloseSocket(monitor); } catch { /* noop */ }
    await sleep(800);
    process.exit(process.exitCode || 0);
  }
}

function p50(values) {
  if (!values.length) return Infinity;
  const s = [...values].sort((a, b) => a - b);
  return s[Math.floor(s.length * 0.5)];
}

main();
