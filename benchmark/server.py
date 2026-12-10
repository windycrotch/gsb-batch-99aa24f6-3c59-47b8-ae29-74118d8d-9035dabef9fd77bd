
"""
Standalone benchmark server.

Runs the real bancho server code (with stubbed infrastructure, see
benchmark/harness.py) as a separate process, so that load-test clients
do not share a GIL with the server. Exposes a small control endpoint for
user creation & convergence checks.

Prints one JSON line with the listening ports, then serves forever:

    {"http": <port>, "irc": <port>, "control": <port>}

Control endpoints:
    POST /create_users?base=<id>&count=<n>  -> [{"name": ..., "password_md5": ...}]
    GET  /counts                            -> {"osu": n, "irc": n, "status": n, ...}
    POST /reset                             -> close all sessions
"""

import json
import sys

try:
    from benchmark import harness
    from benchmark.harness import wait_until
except ImportError:
    import harness
    from harness import wait_until


def main() -> None:
    env = harness.setup()

    # Instrument server-side login processing time
    import time as _time
    from app.protocols.osu.http import HttpOsuHandler
    login_times = []
    phases = {'received': [], 'queued': [], 'processed': [], 'written': []}
    original_process_login = HttpOsuHandler.process_login
    original_handle_login = HttpOsuHandler.handle_login_request
    original_on_success = HttpOsuHandler.on_login_success

    def timed_handle_login(self, request):
        request._bench_received = _time.perf_counter()
        phases['received'].append(request._bench_received)
        return original_handle_login(self, request)

    def timed_process_login(self, request):
        start = _time.perf_counter()
        phases['queued'].append(start - request._bench_received)
        try:
            return original_process_login(self, request)
        finally:
            end = _time.perf_counter()
            login_times.append((end - start) * 1000)
            request._bench_processed = end

    def timed_on_success(self, result, request):
        phases['written'].append(_time.perf_counter() - request._bench_processed)
        phases['processed'].append(_time.perf_counter() - request._bench_received)
        return original_on_success(self, result, request)

    HttpOsuHandler.handle_login_request = timed_handle_login
    HttpOsuHandler.process_login = timed_process_login
    HttpOsuHandler.on_login_success = timed_on_success

    from twisted.web.resource import Resource
    from twisted.web.server import Site
    from twisted.internet import reactor

    class Control(Resource):
        isLeaf = True

        def render_POST(self, request):
            if request.path == b'/create_users':
                base = int(request.args.get(b'base', [b'100000'])[0])
                count = int(request.args.get(b'count', [b'200'])[0])
                users = []

                # Reset timing instrumentation for the next round
                login_times.clear()
                for values in phases.values():
                    values.clear()

                for i in range(count):
                    user, password_md5 = env.store.create(
                        base + i,
                        f'loaduser{base + i}'
                    )
                    users.append({
                        'id': user.id,
                        'name': user.name,
                        'password_md5': password_md5,
                    })

                request.setHeader('content-type', 'application/json')
                return json.dumps(users).encode()

            if request.path == b'/reset':
                env.close_all_sessions()
                return b'ok'

            request.setResponseCode(404)
            return b''

        def render_GET(self, request):
            if request.path == b'/queue':
                request.setHeader('content-type', 'application/json')
                return json.dumps({
                    'do_later': env.session.tasks.do_later_executor._work_queue.qsize(),
                }).encode()

            if request.path == b'/timing':
                received = sorted(phases['received'])
                request.setHeader('content-type', 'application/json')
                return json.dumps({
                    'process_ms': sorted(login_times),
                    'queue_wait_ms': sorted(x * 1000 for x in phases['queued']),
                    'write_wait_ms': sorted(x * 1000 for x in phases['written']),
                    'total_server_ms': sorted(x * 1000 for x in phases['processed']),
                    'received_spread_ms': (received[-1] - received[0]) * 1000 if received else 0,
                }).encode()

            if request.path == b'/counts':
                counts = env.activity_counts()
                payload = {
                    'osu': counts['osu'],
                    'irc': counts['irc'],
                    'status': len(env.status_cache),
                    'mapped_osu': len(env.players.osu_id_mapping),
                    'mapped_irc': len(env.players.irc_id_mapping),
                }
                request.setHeader('content-type', 'application/json')
                return json.dumps(payload).encode()

            request.setResponseCode(404)
            return b''

    def listen_control():
        from twisted.internet import reactor as r
        port = r.listenTCP(0, Site(Control()), interface='127.0.0.1')
        return port.getHost().port

    from twisted.internet import threads
    control_port = threads.blockingCallFromThread(env.reactor, listen_control)

    print(json.dumps({
        'http': env.http_port,
        'irc': env.irc_port,
        'control': control_port,
    }), flush=True)

    # Keep the process alive (the reactor runs in a daemon thread)
    while True:
        import time
        time.sleep(3600)


if __name__ == '__main__':
    sys.exit(main())
