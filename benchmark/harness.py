
"""
Shared test harness for the bancho session-management benchmarks.

It runs the *real* server code (HTTP osu! endpoint, TCP IRC endpoint,
Players collection, client login/logout logic) in-process, while stubbing
out the external infrastructure that is not under test:

- Postgres      -> in-memory user store (repository functions are patched)
- Redis         -> in-memory fake (only the commands used on these paths)
- GeoIP lookup  -> local stub (avoids web requests for local IPs)
- Webhooks/mail -> disabled via config

Usage:
    import harness
    env = harness.setup()   # returns HarnessEnv with ports & helpers
"""

import hashlib
import os
import sys
import threading
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)
os.chdir(REPO_ROOT)

# Configuration must be set before `app.session` is imported,
# because the config object is created at import time
os.environ.setdefault('POSTGRES_PASSWORD', 'benchmark')
os.environ.setdefault('POSTGRES_USER', 'bancho')
os.environ.setdefault('POSTGRES_DATABASE', 'bancho')
os.environ.setdefault('POSTGRES_HOST', 'localhost')
os.environ.setdefault('REDIS_HOST', 'localhost')
os.environ.setdefault('BANCHO_WORKERS', '16')
os.environ.setdefault('IRC_ENABLED', 'true')
os.environ.setdefault('DISABLE_CLIENT_VERIFICATION', 'true')
os.environ.setdefault('MENUICON_IMAGE', '')
os.environ.setdefault('MENUICON_URL', '')


import bcrypt
import requests


class FakePipeline:
    def __init__(self, redis: "FakeRedis") -> None:
        self.redis = redis
        self.commands = []

    def set(self, key, value):
        self.commands.append(('set', key, value))
        return self

    def execute(self):
        for command, key, value in self.commands:
            if command == 'set':
                self.redis.set(key, value)
        self.commands.clear()
        return []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeRedis:
    """Minimal in-memory redis replacement for the commands used on the
    login/logout/session paths (activity gauges, status keys, locks)."""

    def __init__(self) -> None:
        self.data = {}
        self.lock = threading.Lock()

    def get(self, key):
        with self.lock:
            return self.data.get(key)

    def set(self, key, value, ex=None, **kwargs):
        with self.lock:
            self.data[key] = (
                value if isinstance(value, (str, bytes))
                else str(value)
            )
        return True

    def delete(self, *keys):
        with self.lock:
            for key in keys:
                self.data.pop(key, None)
        return True

    def mget(self, *keys):
        with self.lock:
            return [self.data.get(key) for key in keys]

    def exists(self, key):
        with self.lock:
            return key in self.data

    def expire(self, key, seconds):
        return True

    def publish(self, channel, message):
        return 0

    def pipeline(self):
        return FakePipeline(self)


class FakeSession:
    """Stands in for a sqlalchemy session; repository functions are
    patched out, so this only needs to satisfy the context manager API."""

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


class FakeDatabase:
    def managed_session(self, autocommit: bool = True):
        from contextlib import contextmanager

        @contextmanager
        def ctx():
            yield FakeSession()

        return ctx()


class UserStore:
    """In-memory user repository backing the patched repository functions."""

    def __init__(self) -> None:
        self.users = {}
        self.lock = threading.Lock()

    def create(self, user_id: int, name: str, password: str | None = None):
        from app.common.database.objects import DBUser, DBStats

        password = password or f'pw-{name}'
        password_md5 = hashlib.md5(password.encode()).hexdigest()
        hashed = bcrypt.hashpw(
            password_md5.encode(),
            bcrypt.gensalt(rounds=4)  # keep bcrypt cheap; it is not under test
        ).decode()

        user = DBUser(
            id=user_id,
            name=name,
            safe_name=name.lower().replace(' ', '_'),
            email=f'{name.lower()}@benchmark.local',
            bcrypt=hashed,
            country='US',
            activated=True,
            restricted=False,
            preferred_mode=0,
            preferred_ranking='global',
            friendonly_dms=False,
            irc_token=f'irc-token-{user_id}',
            is_bot=False,
            silence_end=None,
            avatar_hash=None,
            discord_id=None,
        )
        user.stats = [
            DBStats(
                user_id=user_id,
                mode=mode,
                rank=1,
                peak_rank=1,
                acc=0.99,
                pp=100.0,
                ppv1=100.0,
                playcount=10,
                rscore=1000,
                tscore=2000,
            )
            for mode in range(4)
        ]
        user.relationships = []
        user.target_relationships = []
        user.groups = []

        with self.lock:
            self.users[user_id] = user

        return user, password_md5

    def by_id(self, user_id: int):
        with self.lock:
            return self.users.get(user_id)

    def by_name(self, name: str):
        with self.lock:
            return next(
                (u for u in self.users.values() if u.name.lower() == name.lower()),
                None
            )

    def by_safe_name(self, safe_name: str):
        with self.lock:
            return next(
                (u for u in self.users.values() if u.safe_name == safe_name),
                None
            )


class StatusCache:
    """Records status updates/deletes that would normally go to redis."""

    def __init__(self) -> None:
        self.data = {}
        self.deletes = []
        self.lock = threading.Lock()

    def update(self, player_id, stats, status, hash, version, version_string):
        with self.lock:
            self.data[player_id] = {
                'hash': hash,
                'version': version,
                'version_string': version_string,
            }

    def delete(self, player_id):
        with self.lock:
            self.deletes.append(player_id)
            self.data.pop(player_id, None)

    def delete_count(self, player_id: int) -> int:
        with self.lock:
            return self.deletes.count(player_id)

    def __contains__(self, player_id):
        with self.lock:
            return player_id in self.data

    def __len__(self):
        with self.lock:
            return len(self.data)


# osu! login payload for a b20130815 client
CLIENT_VERSION = 'b20130815'
CLIENT_HASH = ':'.join([
    'a' * 32,   # executable md5
    'adapters', # adapter names
    'b' * 32,   # adapters md5
    'c' * 32,   # uninstall id
    'd' * 32,   # disk signature
])
CLIENT_DATA = f'{CLIENT_VERSION}|0|0|{CLIENT_HASH}|0'


class HarnessEnv:
    def __init__(self, app_module, store, status_cache, http_port, irc_port, reactor):
        self.app = app_module
        self.store = store
        self.status_cache = status_cache
        self.http_port = http_port
        self.irc_port = irc_port
        self.reactor = reactor

    @property
    def players(self):
        return self.app.session.players

    @property
    def session(self):
        return self.app.session

    def osu_login(self, user, password_md5, timeout=30, retries=5):
        """Perform a real osu! login over HTTP. Returns (latency_seconds, token)."""
        body = f'{user.name}\n{password_md5}\n{CLIENT_DATA}\n'
        last_error = None

        for _ in range(retries):
            try:
                start = time.perf_counter()
                response = requests.post(
                    f'http://127.0.0.1:{self.http_port}/',
                    data=body.encode(),
                    headers={'User-Agent': 'osu!'},
                    timeout=timeout,
                )
                latency = time.perf_counter() - start
                token = response.headers.get('cho-token', '')
                assert response.status_code == 200, f'Login failed: {response.status_code}'
                assert token, f'No cho-token received for {user.name}: {response.content!r}'
                return latency, token
            except (requests.ConnectionError, ConnectionError) as e:
                # Ephemeral port contention on busy machines; retry
                last_error = e
                time.sleep(0.2)

        raise last_error

    def osu_logout(self, token, retries=5):
        """Send a real OsuExit packet for the given session token."""
        import struct

        # OsuExit (client packet id 2), s32 "updating" flag payload, no compression
        data = struct.pack('<HBI', 2, 0, 4) + struct.pack('<i', 0)
        last_error = None

        for _ in range(retries):
            try:
                response = requests.post(
                    f'http://127.0.0.1:{self.http_port}/',
                    data=data,
                    headers={'User-Agent': 'osu!', 'osu-token': token},
                    timeout=30,
                )
                assert response.status_code == 200
                return response
            except (requests.ConnectionError, ConnectionError) as e:
                last_error = e
                time.sleep(0.2)

        raise last_error

    def close_all_sessions(self, timeout=10):
        """Close every remaining session and wait for the offline state to converge."""
        for player in list(self.players):
            try:
                player.close_connection('test cleanup')
            except Exception:
                pass

        elapsed = wait_until(
            lambda: (
                self.activity_counts()['osu'] == 0
                and self.activity_counts()['irc'] == 0
                and len(self.players.osu_id_mapping) == 0
                and len(self.players.irc_id_mapping) == 0
            ),
            timeout=timeout,
        )
        assert elapsed is not None, (
            f'Sessions did not converge to offline: {self.activity_counts()}'
        )

    def activity_counts(self):
        from app.common.cache import activity
        return activity.get_all()


def wait_until(predicate, timeout=5.0, interval=0.005):
    """Poll predicate until it is true; returns elapsed seconds or None on timeout."""
    start = time.perf_counter()
    while time.perf_counter() - start < timeout:
        if predicate():
            return time.perf_counter() - start
        time.sleep(interval)
    return None


def setup() -> HarnessEnv:
    """Install all stubs, start the reactor & servers, return the environment."""
    store = UserStore()
    status_cache = StatusCache()

    import app
    import app.session

    # On Windows, twisted accepts only one connection per event loop
    # iteration ("win32 event loop breaks if we do more than one accept()").
    # Production runs on Linux, where 100 connections are accepted per
    # iteration. Lift the limit here, so that local benchmarks measure the
    # same accept batching behavior as the Linux deployment.
    if sys.platform == 'win32':
        from twisted.internet import tcp
        tcp.platformType = 'posix'

    # --- Stub out external infrastructure ---
    fake_redis = FakeRedis()
    app.session.redis = fake_redis
    app.session.database = FakeDatabase()
    app.session.events.submit = lambda *args, **kwargs: None

    # Initialize activity gauges, so that activity.get_all() works
    # before the first update_usercount call
    fake_redis.set('bancho:activity:osu', 0)
    fake_redis.set('bancho:activity:irc', 0)
    fake_redis.set('bancho:activity:mp', 0)

    from app.common.cache import status, leaderboards
    from app.common.database import (
        users, groups, stats, logins, clients, releases,
        infringements, histories
    )
    from app.common.helpers import activity as activity_helper
    from app.common.helpers import location
    from app.common.helpers.external.location import Geolocation

    # Status cache (redis) -> observable in-memory cache
    status.update = status_cache.update
    status.delete = status_cache.delete

    # Leaderboards (redis) -> no-ops / fixed ranks
    leaderboards.update = lambda *args, **kwargs: None
    leaderboards.remove_country = lambda *args, **kwargs: None
    leaderboards.global_rank = lambda *args, **kwargs: 1
    leaderboards.total_score_rank = lambda *args, **kwargs: 1
    leaderboards.score_rank = lambda *args, **kwargs: 1
    leaderboards.clears_rank = lambda *args, **kwargs: 1
    leaderboards.ppv1_rank = lambda *args, **kwargs: 1

    # User repository (postgres) -> in-memory store
    users.fetch_by_name_case_insensitive = lambda name, session=None: store.by_name(name)
    users.fetch_by_safe_name = lambda name, session=None: store.by_safe_name(name)
    users.fetch_by_id = lambda user_id, *args, **kwargs: store.by_id(user_id)
    users.update = lambda user_id, updates, session=None: None
    users.fetch_irc_token = lambda safe_name: None

    # Other repositories
    groups.fetch_bancho_permissions = lambda user_id, session=None: 1
    logins.create = lambda *args, **kwargs: None
    clients.fetch_without_executable = lambda *args, **kwargs: object()
    clients.fetch_hardware_only = lambda *args, **kwargs: []
    clients.create = lambda *args, **kwargs: None
    clients.is_verified = lambda *args, **kwargs: True
    releases.official_file_exists = lambda *args, **kwargs: True
    infringements.fetch_recent_by_action = lambda *args, **kwargs: None
    histories.update_rank = lambda *args, **kwargs: None
    stats.create = lambda user_id, mode, session=None: None

    # Activity feed (redis events) -> no-op
    activity_helper.submit = lambda *args, **kwargs: None

    # Geolocation (geoip web lookup) -> local stub
    location.fetch_geolocation = lambda ip: Geolocation()

    # BanchoBot stub (only attributes used on these paths)
    from app.clients.irc import IrcClient
    banchobot = IrcClient('127.0.0.1', 0)
    banchobot.id = 999_999_999
    banchobot.name = 'BanchoBot'
    app.session.banchobot = banchobot

    # --- Start reactor & servers ---
    from twisted.internet import reactor, threads
    from app.servers import HttpBanchoFactory, TcpIrcFactory

    reactor.suggestThreadPoolSize(int(os.environ['BANCHO_WORKERS']))

    reactor_thread = threading.Thread(
        target=reactor.run,
        kwargs={'installSignalHandlers': False},
        daemon=True,
        name='reactor',
    )
    reactor_thread.start()

    def listen():
        http = reactor.listenTCP(0, HttpBanchoFactory(), interface='127.0.0.1', backlog=1024)
        irc = reactor.listenTCP(0, TcpIrcFactory(), interface='127.0.0.1', backlog=1024)
        return http.getHost().port, irc.getHost().port

    http_port, irc_port = threads.blockingCallFromThread(reactor, listen)

    return HarnessEnv(app, store, status_cache, http_port, irc_port, reactor)
