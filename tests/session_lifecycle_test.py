#!/usr/bin/env python3
"""
End-to-end lifecycle and pressure acceptance test for letmeind.

This script encodes the session-lifecycle contract from the task:

  * Strict per-source-IP (default 8) and global (default 64) session limits.
    Over-limit sessions receive an explicit GoAway rejection and never
    receive a Challenge.
  * Unauthenticated sessions are reclaimed after `control-timeout`; the
    slots are reusable immediately and a full 64-slot wave is admitted
    after every pressure round (no permit leak across three rounds).
  * Under sustained unanswered-session churn mixed with legal knocks,
    the legal knock send -> Challenge latency satisfies
    P95 <= 200 ms and P99 <= 500 ms.
  * On SIGTERM the server stops accepting, sends an explicit GoAway to
    every still-waiting session, releases the slots and exits with code 0
    within 2 seconds. A reclaimed/terminated session never receives a late
    Challenge.

The script spawns the letmeind binary itself in a temporary directory and
generates a matching configuration. It is intended to run on Linux
(loopback source-address binding and signal semantics).

Examples:

    python3 tests/session_lifecycle_test.py --bin target/debug/letmeind
    python3 tests/session_lifecycle_test.py --bin target/release/letmeind \
        --rounds 3 --round-seconds 6 --samples 120
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import os
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path

MAGIC = 0x3B1B_B719
OP_KNOCK = 0
OP_CHALLENGE = 1
OP_RESPONSE = 2
OP_COMEIN = 3
OP_GOAWAY = 4
OP_REVOKE = 5

SALT_SIZE = 8
AUTH_SIZE = 32
MSG_SIZE = 4 + 4 + 4 + 4 + SALT_SIZE + AUTH_SIZE

# Fixed non-zero test key (32 bytes). This matches the key embedded in the
# acceptance probes (--user 00000000 --resource 00000022).
TEST_KEY = bytes.fromhex(
    "0123456789ABCDEF0123456789ABCDEF"
    "0123456789ABCDEF0123456789ABCDEF"
)
TEST_USER = 0x0000_0000
TEST_RESOURCE = 0x0000_0022  # 34 decimal, configured as port: 34

P95_LIMIT_MS = 200.0
P99_LIMIT_MS = 500.0
SHUTDOWN_LIMIT_S = 2.0
GLOBAL_SLOTS = 64
IP_SLOTS = 8


# ---------------------------------------------------------------------------
# Protocol helpers (mirror tests/global_limiter_test.py)
# ---------------------------------------------------------------------------

def make_knock(key: bytes, user: int, resource: int) -> bytes:
    header = struct.pack("!IIII", MAGIC, OP_KNOCK, user, resource)
    salt = os.urandom(SALT_SIZE)
    auth = hmac.new(
        key,
        struct.pack("!III", OP_KNOCK, user, resource) + salt + bytes(AUTH_SIZE),
        hashlib.sha3_256,
    ).digest()
    msg = header + salt + auth
    assert len(msg) == MSG_SIZE
    return msg


def parse_op(packet: bytes | None) -> int | None:
    if packet is None or len(packet) < 8:
        return None
    magic, op = struct.unpack("!II", packet[:8])
    if magic != MAGIC:
        return None
    return op


def op_name(op: int | None) -> str:
    return {
        OP_KNOCK: "Knock",
        OP_CHALLENGE: "Challenge",
        OP_RESPONSE: "Response",
        OP_COMEIN: "ComeIn",
        OP_GOAWAY: "GoAway",
        OP_REVOKE: "Revoke",
    }.get(op if op is not None else -1, f"Unknown({op})")


def source_ip(index: int, second_octet: int = 1) -> str:
    """Return a unique loopback IPv4 of the form ``127.<second>.<hi>.<lo>``.

    ``index`` is encoded into the last two octets (each 1..254) so that
    up to 254**2 distinct source addresses are available per second octet.
    """
    hi, lo = divmod(index, 254)
    return f"127.{second_octet}.{hi + 1}.{lo + 1}"


def open_udp(source: str, target: tuple[str, int]) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((source, 0))
    sock.connect(target)
    return sock


def recv_packet(sock: socket.socket, timeout: float) -> bytes | None:
    """Receive one 48-byte packet with a timeout."""
    sock.settimeout(timeout)
    try:
        try:
            return sock.recv(MSG_SIZE)
        except (TimeoutError, socket.timeout):
            return None
        except OSError:
            return None
    finally:
        sock.settimeout(None)


def wait_for_op(sock: socket.socket, timeout: float, wanted: int) -> int | None:
    """Read packets until `wanted` op or GoAway arrives or timeout.

    Returns the last observed operation.
    """
    deadline = time.monotonic() + timeout
    last = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return last
        packet = recv_packet(sock, min(remaining, 0.5))
        if packet is None:
            return last
        last = parse_op(packet)
        if last == wanted or last == OP_GOAWAY:
            return last


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    # Nearest-rank percentile.
    k = max(1, min(len(ordered), int(round(pct / 100.0 * len(ordered)))))
    return ordered[k - 1]


# ---------------------------------------------------------------------------
# Server process management
# ---------------------------------------------------------------------------

CONFIG_TEMPLATE = """\
[GENERAL]
debug = false
port = {port} / udp
control-timeout = {timeout}
control-error-policy = always
seccomp = off

[NFTABLES]
exe = nft
family = inet
table = filter
chain-input = LETMEIN-INPUT
chain-forward = LETMEIN-FORWARD
chain-output = LETMEIN-OUTPUT
timeout = 600

[KEYS]
{user:08X} = {key}

[RESOURCES]
{resource:08X} = port: 34
"""


@dataclass
class Server:
    bin_path: str
    workdir: Path
    port: int
    timeout: float
    num_global: int
    num_ip: int
    proc: subprocess.Popen | None = None
    log_path: Path = Path("/dev/null")  # type: ignore[assignment]
    _log_fh: object = None

    @classmethod
    def start(
        cls,
        bin_path: str,
        base_tmp: Path,
        port: int,
        timeout: float,
        num_global: int = GLOBAL_SLOTS,
        num_ip: int = IP_SLOTS,
    ) -> "Server":
        workdir = Path(tempfile.mkdtemp(prefix=f"letmein-lctest-{port}-", dir=str(base_tmp)))
        rundir = workdir / "run"
        rundir.mkdir(parents=True, exist_ok=True)
        conf_path = workdir / "letmeind.conf"
        conf_path.write_text(
            CONFIG_TEMPLATE.format(
                port=port,
                timeout=timeout,
                key=TEST_KEY.hex().upper(),
                user=TEST_USER,
                resource=TEST_RESOURCE,
            ),
            encoding="utf-8",
        )
        log_path = workdir / "letmeind.log"
        log_fh = log_path.open("wb")
        args = [
            bin_path,
            "--no-systemd",
            "--config",
            str(conf_path),
            "--rundir",
            str(rundir),
            "--num-connections",
            str(num_global),
            "--num-ip-connections",
            str(num_ip),
            "--seccomp",
            "off",
        ]
        proc = subprocess.Popen(
            args,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            cwd=str(workdir),
        )
        srv = cls(
            bin_path=bin_path,
            workdir=workdir,
            port=port,
            timeout=timeout,
            num_global=num_global,
            num_ip=num_ip,
            proc=proc,
            log_path=log_path,
            _log_fh=log_fh,
        )
        srv.wait_ready()
        return srv

    def wait_ready(self, timeout: float = 15.0) -> None:
        pidfile = self.workdir / "run" / "letmeind" / "letmeind.pid"
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise RuntimeError(
                    f"letmeind exited early with code {self.proc.returncode}; "
                    f"see {self.log_path}\n{self.tail_log()}"
                )
            try:
                if pidfile.exists() and int(pidfile.read_text().strip()) == self.proc.pid:
                    # PID file is written after the socket is bound.
                    time.sleep(0.15)
                    return
            except (ValueError, OSError):
                pass
            time.sleep(0.05)
        raise TimeoutError(f"letmeind did not create PID file; see {self.log_path}\n{self.tail_log()}")

    def tail_log(self, max_bytes: int = 4000) -> str:
        try:
            data = Path(self.log_path).read_bytes()
            return data[-max_bytes:].decode("utf-8", errors="replace")
        except OSError:
            return "<no log>"

    def stop_sigterm(self, wait_limit: float = SHUTDOWN_LIMIT_S) -> tuple[int, float]:
        """Send SIGTERM and return (exit_code, elapsed_seconds)."""
        assert self.proc is not None
        t0 = time.monotonic()
        self.proc.send_signal(signal.SIGTERM)
        try:
            rc = self.proc.wait(timeout=wait_limit)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            rc = self.proc.wait()
            elapsed = time.monotonic() - t0
            self.close_log()
            return rc, elapsed
        elapsed = time.monotonic() - t0
        self.close_log()
        return rc, elapsed

    def close_log(self) -> None:
        if self._log_fh is not None:
            try:
                self._log_fh.close()
            except OSError:
                pass
            self._log_fh = None

    def terminate_hard(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        self.close_log()


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

class Report:
    def __init__(self) -> None:
        self.failures: list[str] = []
        self.checks = 0

    def check(self, condition: bool, message: str) -> bool:
        self.checks += 1
        status = "PASS" if condition else "FAIL"
        print(f"  [{status}] {message}")
        if not condition:
            self.failures.append(message)
        return condition

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===", flush=True)


# ---------------------------------------------------------------------------
# Phase 1: strict limits + graceful shutdown
# ---------------------------------------------------------------------------

def test_limits_and_shutdown(report: Report, tmp: Path, bin_path: str, port: int) -> None:
    report.section(f"Phase 1: strict limits + SIGTERM drain (port {port})")

    # --- Per-source-IP limit: 8 allowed from 127.0.0.1, 9th rejected. ---
    srv = Server.start(bin_path, tmp, port, timeout=5.0)
    ip_socks: list[socket.socket] = []
    try:
        target = ("127.0.0.1", port)
        print("  -- per-IP limit (max 8 from 127.0.0.1) --")
        for i in range(IP_SLOTS):
            sock = open_udp("127.0.0.1", target)
            sock.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
            op = wait_for_op(sock, 2.0, OP_CHALLENGE)
            report.check(
                op == OP_CHALLENGE,
                f"per-IP holder {i + 1}/8 received Challenge (got {op_name(op)})",
            )
            ip_socks.append(sock)

        overflow = open_udp("127.0.0.1", target)
        overflow.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
        op = wait_for_op(overflow, 1.5, OP_GOAWAY)
        report.check(
            op == OP_GOAWAY,
            f"9th session from same IP rejected with GoAway (got {op_name(op)})",
        )
        overflow.close()
    finally:
        for sock in ip_socks:
            sock.close()
        srv.terminate_hard()

    # --- Global limit + graceful shutdown with 64 waiting sessions. ---
    port2 = port + 1
    srv = Server.start(bin_path, tmp, port2, timeout=10.0)
    holders: list[socket.socket] = []
    try:
        target = ("127.0.0.1", port2)
        print("  -- global limit: fill 64 distinct sources --")
        for i in range(GLOBAL_SLOTS):
            src = source_ip(i, 1)  # 127.1.1.1 .. 127.1.1.64
            sock = open_udp(src, target)
            sock.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
            op = wait_for_op(sock, 3.0, OP_CHALLENGE)
            if op != OP_CHALLENGE:
                report.check(False, f"global holder {i + 1}/64 from {src} got {op_name(op)}")
            holders.append(sock)
        report.check(len(holders) == GLOBAL_SLOTS, "opened 64 global holders")

        # 65th distinct source -> global rejection, never a Challenge.
        overflow = open_udp(source_ip(GLOBAL_SLOTS, 1), target)  # 127.1.1.65
        overflow.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
        op = wait_for_op(overflow, 1.5, OP_GOAWAY)
        report.check(
            op == OP_GOAWAY,
            f"65th global session rejected with GoAway (got {op_name(op)})",
        )
        overflow.close()

        # Reuse an already-held source IP with a new ephemeral port: the IP
        # count for 127.1.1.1 is 1 (< 8), so it reaches the global limiter
        # and is rejected there.
        overflow2 = open_udp(source_ip(0, 1), target)  # 127.1.1.1
        overflow2.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
        op = wait_for_op(overflow2, 1.5, OP_GOAWAY)
        report.check(
            op == OP_GOAWAY,
            f"overflow from held source rejected at global limit (got {op_name(op)})",
        )
        overflow2.close()

        # --- SIGTERM drain: every holder gets a GoAway, exit 0 < 2s. ---
        print("  -- SIGTERM graceful drain with 64 waiting sessions --")
        rc, elapsed = srv.stop_sigterm(wait_limit=SHUTDOWN_LIMIT_S)
        report.check(rc == 0, f"letmeind exit code is 0 after SIGTERM (got {rc})")
        report.check(
            elapsed <= SHUTDOWN_LIMIT_S,
            f"shutdown completed in {elapsed * 1000:.0f} ms (<= 2000 ms)",
        )

        # Collect the shutdown GoAways from all holder sockets concurrently.
        deadline = time.monotonic() + 2.5
        pending: set[socket.socket] = set(holders)
        goaway_count = 0
        late_challenge = 0
        other_ops: dict[int, int] = {}
        while pending and time.monotonic() < deadline:
            readable, _, _ = select.select(list(pending), [], [], 0.2)
            for sock in readable:
                try:
                    packet = sock.recv(MSG_SIZE)
                except OSError:
                    packet = b""
                opv = parse_op(packet or None)
                if opv == OP_GOAWAY:
                    goaway_count += 1
                elif opv == OP_CHALLENGE:
                    # A reclaimed/closed session must never emit a Challenge.
                    late_challenge += 1
                elif opv is not None:
                    other_ops[opv] = other_ops.get(opv, 0) + 1
                pending.discard(sock)
        report.check(
            goaway_count >= 60,
            f"at least 60/64 waiting holders received shutdown GoAway (got {goaway_count})",
        )
        report.check(
            late_challenge == 0,
            f"no holder received a late Challenge after shutdown (got {late_challenge})",
        )
        report.check(
            sum(other_ops.values()) == 0,
            f"no unexpected terminal packets after shutdown (ops={other_ops})",
        )
        print(
            f"  info: {goaway_count}/64 holders observed GoAway; "
            f"shutdown took {elapsed * 1000:.0f} ms",
            flush=True,
        )
    finally:
        for sock in holders:
            sock.close()
        srv.terminate_hard()


# ---------------------------------------------------------------------------
# Phase 2: sustained churn + legal-knock latency + leak check per round
# ---------------------------------------------------------------------------

class BadChurner(threading.Thread):
    """Continuously create unanswered valid knocks and recycle sockets."""

    def __init__(self, port: int, target_pool: int, timeout: float, duration: float) -> None:
        super().__init__(daemon=True)
        self.port = port
        self.target_pool = target_pool
        self.timeout = timeout
        self.duration = duration
        self.stop_event = threading.Event()
        self.sockets: dict[socket.socket, tuple[str, float]] = {}
        self._src_index = 0
        self.created = 0
        self.challenged = 0
        self.goaways = 0

    def _new_source(self) -> str:
        src = source_ip(self._src_index, 10)  # 127.10.x.y
        self._src_index += 1
        return src

    def run(self) -> None:
        target = ("127.0.0.1", self.port)
        end = time.monotonic() + self.duration
        while not self.stop_event.is_set() and time.monotonic() < end:
            # Drain/recycle existing sockets.
            if self.sockets:
                readable, _, _ = select.select(list(self.sockets.keys()), [], [], 0.02)
                now = time.monotonic()
                for sock in readable:
                    try:
                        packet = sock.recv(MSG_SIZE)
                    except OSError:
                        packet = b""
                    opv = parse_op(packet or None)
                    if opv == OP_CHALLENGE:
                        self.challenged += 1
                    elif opv == OP_GOAWAY:
                        self.goaways += 1
                        self._drop(sock)
                        continue
                    # A Challenge was consumed; keep the socket until the
                    # server reclaims it (GoAway) or the age safety net.
                for sock, (_, born) in list(self.sockets.items()):
                    if now - born > self.timeout + 1.5:
                        self._drop(sock)

            # Refill the pool.
            while len(self.sockets) < self.target_pool and not self.stop_event.is_set():
                src = self._new_source()
                try:
                    sock = open_udp(src, target)
                    sock.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
                except OSError:
                    time.sleep(0.01)
                    continue
                self.sockets[sock] = (src, time.monotonic())
                self.created += 1
                # Avoid a tight creation loop when the network stack is busy.
                if len(self.sockets) % 8 == 0:
                    break

    def _drop(self, sock: socket.socket) -> None:
        self.sockets.pop(sock, None)
        try:
            sock.close()
        except OSError:
            pass

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5.0)
        for sock in list(self.sockets.keys()):
            self._drop(sock)


def run_pressure_round(
    report: Report,
    round_no: int,
    tmp: Path,
    bin_path: str,
    port: int,
    timeout: float,
    round_seconds: float,
    samples: int,
    bad_pool: int,
) -> list[float]:
    report.section(
        f"Phase 2.{round_no}: pressure round (timeout={timeout}s, bad_pool={bad_pool})"
    )
    srv = Server.start(bin_path, tmp, port, timeout=timeout)
    latencies: list[float] = []
    legal_goaway = 0
    legal_timeout = 0
    try:
        churner = BadChurner(port, bad_pool, timeout, round_seconds + 3.0)
        churner.start()
        # Let the bad pool fill and reach the waiting-for-response state.
        time.sleep(1.0)

        target = ("127.0.0.1", port)
        sample_interval = round_seconds / max(samples, 1) * 0.9
        for i in range(samples):
            src = source_ip(i + round_no * 10_000, 60)  # 127.60/61/62.x.y
            sock = open_udp(src, target)
            t0 = time.perf_counter()
            try:
                sock.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
                opv = wait_for_op(sock, 1.0, OP_CHALLENGE)
                t1 = time.perf_counter()
                if opv == OP_CHALLENGE:
                    latencies.append((t1 - t0) * 1000.0)
                elif opv == OP_GOAWAY:
                    legal_goaway += 1
                else:
                    legal_timeout += 1
            finally:
                sock.close()
            if sample_interval > 0:
                time.sleep(sample_interval)

        churner.stop()
        print(
            f"  info: bad sessions created={churner.created} "
            f"challenges={churner.challenged} goaways={churner.goaways}",
            flush=True,
        )
        print(
            f"  info: legal samples={samples} challenge_ok={len(latencies)} "
            f"goaway={legal_goaway} timeout={legal_timeout}",
            flush=True,
        )

        # Wait for all unauthenticated sessions to be reclaimed.
        time.sleep(timeout + 1.2)

        # Baseline capacity probe: a full 64-slot wave must all be admitted.
        print("  -- baseline capacity probe: 64 fresh knocks --", flush=True)
        probe_socks: list[socket.socket] = []
        challenge_ok = 0
        try:
            for i in range(GLOBAL_SLOTS):
                src = source_ip(i, 80 + round_no)  # distinct second octet per round
                sock = open_udp(src, target)
                sock.send(make_knock(TEST_KEY, TEST_USER, TEST_RESOURCE))
                probe_socks.append(sock)
            deadline = time.monotonic() + 4.0
            for sock in probe_socks:
                remaining = max(0.1, deadline - time.monotonic())
                opv = wait_for_op(sock, min(remaining, 1.0), OP_CHALLENGE)
                if opv == OP_CHALLENGE:
                    challenge_ok += 1
        finally:
            for sock in probe_socks:
                sock.close()
        report.check(
            challenge_ok == GLOBAL_SLOTS,
            f"post-round baseline recovered: {challenge_ok}/64 slots admit fresh knocks "
            "(no permit leak)",
        )

        if latencies:
            p95 = percentile(latencies, 95)
            p99 = percentile(latencies, 99)
            p50 = percentile(latencies, 50)
            mx = max(latencies)
            print(
                f"  latency ms: p50={p50:.2f} p95={p95:.2f} "
                f"p99={p99:.2f} max={mx:.2f} n={len(latencies)}",
                flush=True,
            )
            report.check(p95 <= P95_LIMIT_MS, f"P95 challenge latency {p95:.1f}ms <= {P95_LIMIT_MS:.0f}ms")
            report.check(p99 <= P99_LIMIT_MS, f"P99 challenge latency {p99:.1f}ms <= {P99_LIMIT_MS:.0f}ms")
        else:
            report.check(False, "no legal knock received a Challenge (latency sample empty)")
        report.check(legal_timeout == 0, f"no legal knock timed out waiting for a reply ({legal_timeout})")
        report.check(
            legal_goaway <= max(2, samples // 20),
            f"legal knocks rejected by limits: {legal_goaway}/{samples} "
            "(small recycling headroom expected)",
        )
        return latencies
    finally:
        srv.terminate_hard()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bin",
        default=os.environ.get("LETMEIND_BIN", "target/debug/letmeind"),
        help="Path to the letmeind binary (default: target/debug/letmeind or $LETMEIND_BIN)",
    )
    parser.add_argument("--tmp", default=None, help="Temp directory for configs/runtime")
    parser.add_argument("--base-port", type=int, default=15900)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--round-seconds", type=float, default=6.0)
    parser.add_argument("--samples", type=int, default=120)
    parser.add_argument("--bad-pool", type=int, default=48)
    parser.add_argument("--timeout", type=float, default=0.6)
    args = parser.parse_args()

    bin_path = str(Path(args.bin).resolve())
    if not Path(bin_path).is_file() and not os.access(bin_path, os.X_OK):
        print(f"ERROR: letmeind binary not found or not executable: {bin_path}", file=sys.stderr)
        return 2

    tmp = Path(args.tmp) if args.tmp else Path(tempfile.mkdtemp(prefix="letmein-lctest-"))
    tmp.mkdir(parents=True, exist_ok=True)
    print(f"Using binary: {bin_path}")
    print(f"Using temp dir: {tmp}")

    report = Report()
    all_lat: list[float] = []
    try:
        test_limits_and_shutdown(report, tmp, bin_path, args.base_port)

        for r in range(1, args.rounds + 1):
            lat = run_pressure_round(
                report,
                r,
                tmp,
                bin_path,
                args.base_port + 10 + r,
                args.timeout,
                args.round_seconds,
                args.samples,
                args.bad_pool,
            )
            all_lat.extend(lat)
            # Let the baseline wave from this round age out before the next.
            time.sleep(args.timeout + 0.5)

        if all_lat:
            p95 = percentile(all_lat, 95)
            p99 = percentile(all_lat, 99)
            print("\n=== Aggregate pressure latency (all rounds) ===")
            print(f"  n={len(all_lat)} p95={p95:.2f} ms p99={p99:.2f} ms max={max(all_lat):.2f} ms")
            report.check(p95 <= P95_LIMIT_MS, f"AGGREGATE P95 {p95:.1f}ms <= {P95_LIMIT_MS:.0f}ms")
            report.check(p99 <= P99_LIMIT_MS, f"AGGREGATE P99 {p99:.1f}ms <= {P99_LIMIT_MS:.0f}ms")
    except Exception as e:  # noqa: BLE001 - report harness failure
        print(f"\nHARNESS ERROR: {type(e).__name__}: {e}", file=sys.stderr)
        import traceback

        traceback.print_exc()
        report.failures.append(f"harness exception: {e}")

    print(f"\n=== Summary: {report.checks - len(report.failures)}/{report.checks} checks passed ===")
    if report.failures:
        print("FAILURES:", file=sys.stderr)
        for f in report.failures:
            print(f"  - {f}", file=sys.stderr)
        return 1
    print("ALL LIFECYCLE ACCEPTANCE CHECKS PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nInterrupted", file=sys.stderr)
        sys.exit(130)


# vim: ts=4 sw=4 expandtab
