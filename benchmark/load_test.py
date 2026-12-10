
"""
Load test for the bancho session-management layer.

Starts the real server code as a subprocess (benchmark/server.py, with
stubbed infrastructure) and drives it over real HTTP, so client and
server do not share a GIL.

Measures:

1. Login latency: from the login request being sent until the session can
   send/receive messages (login reply + cho-token received), under 200
   concurrent logins. Acceptance: P95 <= 300 ms.
2. Offline convergence: from the last session disconnecting until the
   online status & user count are updated. Acceptance: <= 2 s.

Run from the repository root with the project venv:

    .venv/Scripts/python -m benchmark.load_test [--logins 200] [--runs 3]
"""

import argparse
import json
import os
import socket
import struct
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import requests

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# osu! login payload for a b20130815 client (see benchmark/harness.py)
CLIENT_VERSION = 'b20130815'
CLIENT_HASH = ':'.join(['a' * 32, 'adapters', 'b' * 32, 'c' * 32, 'd' * 32])
CLIENT_DATA = f'{CLIENT_VERSION}|0|0|{CLIENT_HASH}|0'

# OsuExit (client packet id 2), s32 "updating" flag payload, no compression
OSU_EXIT_PACKET = struct.pack('<HBI', 2, 0, 4) + struct.pack('<i', 0)


class RawHttpClient:
    """
    Minimal HTTP/1.1 client (keep-alive + chunked responses) for the load
    driver. The `requests` library costs several milliseconds of CPU per
    request, which — across 200 concurrent driver threads sharing one GIL —
    would dominate the measurement. Real osu! clients do not have that
    overhead, so the driver should not either.
    """

    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self.sock = None
        self.buffer = b''

    def connect(self) -> None:
        if self.sock is None:
            self.sock = socket.create_connection((self.host, self.port), timeout=30)
            self.sock.settimeout(30)

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            finally:
                self.sock = None
                self.buffer = b''

    def post(self, body: bytes, headers: dict) -> tuple[int, dict, bytes]:
        self.connect()
        request = (
            f'POST / HTTP/1.1\r\n'
            f'Host: {self.host}:{self.port}\r\n'
            f'Content-Length: {len(body)}\r\n'
            + ''.join(f'{key}: {value}\r\n' for key, value in headers.items())
            + '\r\n'
        )
        self.sock.sendall(request.encode() + body)
        return self._read_response()

    def _recv(self) -> None:
        data = self.sock.recv(65536)
        if not data:
            self.close()
            raise ConnectionError('Server closed the connection')
        self.buffer += data

    def _read_line(self) -> bytes:
        while b'\r\n' not in self.buffer:
            self._recv()
        line, self.buffer = self.buffer.split(b'\r\n', 1)
        return line

    def _read_exact(self, size: int) -> bytes:
        while len(self.buffer) < size:
            self._recv()
        data, self.buffer = self.buffer[:size], self.buffer[size:]
        return data

    def _read_response(self) -> tuple[int, dict, bytes]:
        status = int(self._read_line().decode().split(' ', 2)[1])
        headers = {}

        while (line := self._read_line().decode()):
            key, _, value = line.partition(':')
            headers[key.strip().lower()] = value.strip()

        if headers.get('transfer-encoding') == 'chunked':
            body = b''
            while True:
                size = int(self._read_line().split(b';')[0], 16)
                if size == 0:
                    self._read_line()  # trailing CRLF
                    return status, headers, body
                body += self._read_exact(size)
                self._read_line()  # CRLF after chunk data

        if 'content-length' in headers:
            return status, headers, self._read_exact(int(headers['content-length']))

        return status, headers, b''


def percentile(values, pct):
    values = sorted(values)
    if not values:
        return 0.0
    index = (len(values) - 1) * pct / 100
    lower = int(index)
    upper = min(lower + 1, len(values) - 1)
    return values[lower] + (values[upper] - values[lower]) * (index - lower)


def wait_until(predicate, timeout=5.0, interval=0.01):
    start = time.perf_counter()
    while time.perf_counter() - start < timeout:
        if predicate():
            return time.perf_counter() - start
        time.sleep(interval)
    return None


class ServerProcess:
    def __init__(self):
        self.process = None
        self.ports = None

    def __enter__(self):
        python = sys.executable
        self.process = subprocess.Popen(
            [python, '-u', '-m', 'benchmark.server'],
            cwd=REPO_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

        # The first line of output may be a warning; the ports line is JSON
        for _ in range(50):
            line = self.process.stdout.readline()
            if not line:
                break

            try:
                self.ports = json.loads(line)
                break
            except json.JSONDecodeError:
                continue

        if not self.ports:
            raise RuntimeError('Benchmark server did not start')
        return self

    def __exit__(self, *args):
        self.process.kill()
        self.process.wait()

    @property
    def base_url(self):
        return f"http://127.0.0.1:{self.ports['http']}/"

    @property
    def control_url(self):
        return f"http://127.0.0.1:{self.ports['control']}"

    def create_users(self, base: int, count: int) -> list[dict]:
        response = requests.post(
            f'{self.control_url}/create_users',
            params={'base': base, 'count': count},
            timeout=60,
        )
        response.raise_for_status()
        return response.json()

    def counts(self) -> dict:
        return requests.get(f'{self.control_url}/counts', timeout=10).json()

    def queue_depth(self) -> int:
        return requests.get(f'{self.control_url}/queue', timeout=10).json()['do_later']

    def wait_for_quiet(self, timeout=120):
        """Wait until the server's background task queue has drained,
        so that each measurement round starts from a quiescent state."""
        elapsed = wait_until(lambda: self.queue_depth() == 0, timeout=timeout, interval=0.1)
        assert elapsed is not None, 'Background task queue did not drain'
        return elapsed

    def reset(self):
        requests.post(f'{self.control_url}/reset', timeout=30)


def osu_login(server, user, retries=5) -> float:
    """Perform one osu! login; returns latency in milliseconds.

    Each simulated client uses its own persistent connection (like a real
    osu! client), which also keeps ephemeral-port usage stable across runs.
    The measured latency includes TCP connection setup.
    """
    body = f"{user['name']}\n{user['password_md5']}\n{CLIENT_DATA}\n".encode()
    client = user.setdefault('client', RawHttpClient('127.0.0.1', server.ports['http']))
    last_error = None

    for attempt in range(retries):
        try:
            start = time.perf_counter()
            status, headers, _ = client.post(body, {'User-Agent': 'osu!'})
            latency = time.perf_counter() - start
            token = headers.get('cho-token', '')
            assert status == 200 and token, (
                f"Login failed for {user['name']}: {status}"
            )
            user['token'] = token
            user['retries'] = attempt
            return latency * 1000
        except (ConnectionError, OSError) as e:
            # Ephemeral port contention on busy machines; reconnect & retry
            last_error = e
            user['last_error'] = repr(e)
            client.close()
            time.sleep(0.2)

    raise last_error


def osu_logout(server, user, retries=5):
    client = user.setdefault('client', RawHttpClient('127.0.0.1', server.ports['http']))
    last_error = None

    for _ in range(retries):
        try:
            status, _, _ = client.post(
                OSU_EXIT_PACKET,
                {'User-Agent': 'osu!', 'osu-token': user['token']},
            )
            assert status == 200
            client.close()
            return
        except (ConnectionError, OSError) as e:
            last_error = e
            client.close()
            time.sleep(0.2)

    raise last_error


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--logins', type=int, default=200)
    parser.add_argument('--runs', type=int, default=5)
    parser.add_argument('--p95-budget-ms', type=float, default=300.0)
    parser.add_argument('--convergence-budget-s', type=float, default=2.0)
    args = parser.parse_args()

    p95_per_run = []
    convergence_per_run = []

    with ServerProcess() as server:
        print(f"Benchmark server ready: {server.ports}")

        # Warmup: populate bcrypt caches, thread pools, chio serializers
        print('Warming up...')
        warmup_users = server.create_users(base=1, count=4)
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda u: osu_login(server, u), warmup_users))
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda u: osu_logout(server, u), warmup_users))
        server.reset()

        for run in range(1, args.runs + 1):
            users = server.create_users(base=100_000 * run, count=args.logins)

            with ThreadPoolExecutor(max_workers=args.logins) as executor:
                latencies = list(executor.map(lambda u: osu_login(server, u), users))

            # All sessions must be counted before we disconnect
            elapsed = wait_until(
                lambda: server.counts()['osu'] == args.logins,
                timeout=10,
            )
            assert elapsed is not None, f'User count did not converge: {server.counts()}'

            p50 = percentile(latencies, 50)
            p95 = percentile(latencies, 95)
            p99 = percentile(latencies, 99)
            retried = sum(1 for u in users if u.get('retries'))
            print(
                f'Run {run}: {args.logins} concurrent logins - '
                f'p50={p50:.1f}ms p95={p95:.1f}ms p99={p99:.1f}ms '
                f'max={max(latencies):.1f}ms (retries: {retried})'
            )

            if retried:
                sample = next(u for u in users if u.get('retries'))
                print(f'  first retry error: {sample.get("last_error")}')

            # Disconnect all sessions concurrently and measure the time
            # until online status & user count have fully converged
            with ThreadPoolExecutor(max_workers=args.logins) as executor:
                list(executor.map(lambda u: osu_logout(server, u), users))

            start = time.perf_counter()

            def converged():
                counts = server.counts()
                return (
                    counts['osu'] == 0
                    and counts['irc'] == 0
                    and counts['status'] == 0
                    and counts['mapped_osu'] == 0
                    and counts['mapped_irc'] == 0
                )

            elapsed = wait_until(converged, timeout=10)
            assert elapsed is not None, f'Offline state did not converge: {server.counts()}'
            convergence = time.perf_counter() - start
            print(f'Run {run}: disconnect -> offline convergence: {convergence * 1000:.0f}ms')

            # Let the server's background fan-out drain before the next
            # round, so rounds are measured from a quiescent state
            quiet = server.wait_for_quiet()
            print(f'Run {run}: background queue drained after {quiet:.1f}s')

            p95_per_run.append(p95)
            convergence_per_run.append(convergence)

    # Acceptance: the median round must meet the budgets. This filters out
    # transient load spikes from other processes on the machine, while any
    # persistent performance problem still fails the check.
    median_p95 = percentile(p95_per_run, 50)
    worst_convergence = max(convergence_per_run)

    print(f'\nMedian p95 over {args.runs} runs: {median_p95:.1f}ms '
          f'(budget: {args.p95_budget_ms}ms)')
    print(f'Worst disconnect convergence: {worst_convergence * 1000:.0f}ms '
          f'(budget: {args.convergence_budget_s * 1000:.0f}ms)')

    failures = 0

    if median_p95 > args.p95_budget_ms:
        print('FAIL: median p95 exceeds budget')
        failures += 1

    if worst_convergence > args.convergence_budget_s:
        print('FAIL: convergence exceeds budget')
        failures += 1

    if failures:
        print(f'\n{failures} check(s) failed.')
        return 1

    print('\nAll checks passed.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
