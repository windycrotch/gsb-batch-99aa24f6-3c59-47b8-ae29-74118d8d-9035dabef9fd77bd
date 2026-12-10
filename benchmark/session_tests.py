
"""
Correctness tests for bancho session management.

Verifies the online-status invariants against the real server code
(see benchmark/harness.py for the stubbed infrastructure):

1. A new osu! login replaces the old session: the old session is closed
   explicitly, is no longer counted, and the account stays online.
2. Concurrent logins of the same account converge to exactly one session.
3. osu! + IRC sessions of one account: closing one protocol keeps the
   account online & visible; only the last session going away clears the
   online status and updates the user count.
4. Concurrent cleanup (client quit vs. heartbeat timeout) runs exactly
   once: no double-decremented user counts, no leftover sessions.

Run from the repository root with the project venv:

    .venv/Scripts/python -m benchmark.session_tests
"""

import socket
import threading
import time

try:
    from benchmark import harness
except ImportError:
    import harness


def irc_connect(env, user, expected_sessions=1, reader=True):
    """Open a real IRC connection and log in. Returns the socket."""
    sock = socket.create_connection(('127.0.0.1', env.irc_port), timeout=10)
    sock.sendall(f'NICK {user.name}\r\nPASS {user.irc_token}\r\n'.encode())

    if reader:
        # Drain server output in the background
        def drain():
            try:
                while sock.recv(4096):
                    pass
            except OSError:
                pass

        threading.Thread(target=drain, daemon=True).start()

    elapsed = harness.wait_until(
        lambda: len(env.players.by_id_irc_all(user.id)) >= expected_sessions,
        timeout=10,
    )
    assert elapsed is not None, f'IRC login for {user.name} did not complete'
    return sock


def test_session_replacement(env):
    """A new login must explicitly close the replaced session, and the
    account must stay online (and counted once) throughout."""
    user, password_md5 = env.store.create(1001, 'replace_me')

    _, token1 = env.osu_login(user, password_md5)
    first_session = env.players.by_id_osu(user.id)
    assert first_session is not None

    _, token2 = env.osu_login(user, password_md5)

    # The old session is closed explicitly and no longer counted
    assert not first_session.logged_in, 'Replaced session was not closed'
    assert env.players.by_token(token1) is None, 'Replaced session still mapped by token'

    second_session = env.players.by_id_osu(user.id)
    assert second_session is not first_session
    assert second_session.logged_in

    # The account is still online, visible, and counted exactly once
    assert env.players.by_id(user.id) is second_session
    assert user.id in env.status_cache, 'Online status was cleared during replacement'
    assert env.status_cache.delete_count(user.id) == 0, 'Status deleted during replacement'

    elapsed = harness.wait_until(
        lambda: env.activity_counts()['osu'] == 1 and len(env.players.osu_id_mapping) == 1,
        timeout=5,
    )
    assert elapsed is not None, f'User count did not converge: {env.activity_counts()}'
    print('ok - session replacement')


def test_concurrent_replacement(env):
    """Many concurrent logins of the same account must converge to exactly
    one active session, with no leftover sessions."""
    user, password_md5 = env.store.create(1002, 'race_login')
    results = []
    lock = threading.Lock()

    def login(_):
        try:
            _, token = env.osu_login(user, password_md5)
            with lock:
                results.append(token)
        except Exception as e:
            # Replaced sessions may see their request fail; that is fine
            with lock:
                results.append(None)

    threads = [threading.Thread(target=login, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    valid_tokens = [
        token for token in results
        if token and env.players.by_token(token) is not None
    ]
    assert len(valid_tokens) <= 1, f'{len(valid_tokens)} sessions still mapped'

    session = env.players.by_id_osu(user.id)
    assert session is not None, 'No active session after concurrent logins'
    assert session.logged_in

    # Exactly one session for this account may remain in the collection
    remaining = [
        p for p in env.players.osu_clients
        if p.id == user.id
    ]
    assert len(remaining) == 1, f'{len(remaining)} leftover sessions'

    elapsed = harness.wait_until(
        lambda: env.activity_counts()['osu'] == 1,
        timeout=5,
    )
    assert elapsed is not None, f'User count did not converge: {env.activity_counts()}'
    print('ok - concurrent replacement')


def test_osu_irc_coexistence(env):
    """Closing the osu! session must not take the account offline while an
    IRC session remains, and vice versa."""
    user, password_md5 = env.store.create(1003, 'both_protocols')

    _, token = env.osu_login(user, password_md5)
    irc_sock = irc_connect(env, user)

    harness.wait_until(lambda: env.activity_counts()['osu'] == 1, timeout=5)
    harness.wait_until(lambda: env.activity_counts()['irc'] == 1, timeout=5)

    # Disconnect the osu! session; the account must stay online via IRC
    env.osu_logout(token)

    elapsed = harness.wait_until(lambda: env.activity_counts()['osu'] == 0, timeout=5)
    assert elapsed is not None, 'osu! count did not drop after osu! logout'

    assert env.players.by_id(user.id) is not None, 'Account went offline with IRC session alive'
    assert user.id in env.status_cache, 'Online status cleared while IRC session alive'
    assert env.status_cache.delete_count(user.id) == 0
    assert env.activity_counts()['irc'] == 1, 'IRC count changed after osu! logout'

    # Now disconnect IRC as well; the account must go offline
    irc_sock.close()

    start = time.perf_counter()
    elapsed = harness.wait_until(
        lambda: (
            env.players.by_id(user.id) is None
            and user.id not in env.status_cache
            and env.activity_counts()['irc'] == 0
        ),
        timeout=5,
    )
    assert elapsed is not None, 'Account did not go offline after last session ended'
    assert time.perf_counter() - start <= 2.0, 'Offline convergence took longer than 2s'
    print('ok - osu!/irc coexistence')


def test_multiple_irc_sessions(env):
    """Multiple IRC sessions of one account count once; the account goes
    offline only when the last one disconnects."""
    user, _ = env.store.create(1004, 'irc_multi')

    sock1 = irc_connect(env, user)
    sock2 = irc_connect(env, user, expected_sessions=2)

    harness.wait_until(lambda: env.activity_counts()['irc'] == 1, timeout=5)
    assert len(env.players.by_id_irc_all(user.id)) == 2

    sock1.close()
    elapsed = harness.wait_until(
        lambda: len(env.players.by_id_irc_all(user.id)) == 1,
        timeout=5,
    )
    assert elapsed is not None, 'First IRC session was not cleaned up'
    assert env.players.by_id(user.id) is not None, 'Account offline with one IRC session left'
    assert env.activity_counts()['irc'] == 1, 'IRC count changed while a session remains'

    sock2.close()
    elapsed = harness.wait_until(
        lambda: env.players.by_id(user.id) is None and env.activity_counts()['irc'] == 0,
        timeout=5,
    )
    assert elapsed is not None, 'Account did not go offline after last IRC session'
    print('ok - multiple irc sessions')


def test_concurrent_close_exactly_once(env):
    """A session closed concurrently (e.g. client quit + heartbeat timeout)
    must be cleaned up exactly once."""
    user, password_md5 = env.store.create(1005, 'race_close')
    env.osu_login(user, password_md5)
    session = env.players.by_id_osu(user.id)
    assert session is not None

    # Count UserQuit broadcasts
    quit_calls = []
    original_send_user_quit = env.players.send_user_quit
    env.players.send_user_quit = lambda quit: (
        quit_calls.append(quit),
        original_send_user_quit(quit),
    )

    threads = [
        threading.Thread(target=session.close_connection, args=('race',))
        for _ in range(16)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    elapsed = harness.wait_until(
        lambda: env.activity_counts()['osu'] == 0 and len(quit_calls) >= 1,
        timeout=5,
    )
    assert elapsed is not None, 'User count did not converge after concurrent close'

    # Cleanup must have run exactly once
    assert len(quit_calls) == 1, f'UserQuit broadcast {len(quit_calls)} times'
    assert env.status_cache.delete_count(user.id) == 1, (
        f'Status deleted {env.status_cache.delete_count(user.id)} times'
    )
    assert env.players.by_id(user.id) is None
    assert len(env.players.osu_id_mapping) == 0
    assert env.activity_counts()['osu'] == 0, 'User count was decremented more than once'
    print('ok - concurrent close exactly once')


def test_heartbeat_timeout_cleanup(env):
    """Simulate a heartbeat timeout racing with an active disconnect:
    the account must converge to offline exactly once."""
    user, password_md5 = env.store.create(1006, 'timeout_race')
    env.osu_login(user, password_md5)
    session = env.players.by_id_osu(user.id)

    # Simulate the ping task and the transport layer closing concurrently
    t1 = threading.Thread(target=session.close_connection, args=('Client timed out',))
    t2 = threading.Thread(target=session.close_connection, args=())
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    elapsed = harness.wait_until(
        lambda: env.activity_counts()['osu'] == 0 and env.players.by_id(user.id) is None,
        timeout=5,
    )
    assert elapsed is not None, 'Did not converge after timeout/quit race'
    assert env.status_cache.delete_count(user.id) == 1
    assert len(env.players.osu_id_mapping) == 0, 'Leftover session in collection'
    print('ok - heartbeat timeout vs quit race')


def main() -> int:
    env = harness.setup()
    print(f'Harness ready (http: {env.http_port}, irc: {env.irc_port})')

    tests = [
        test_session_replacement,
        test_concurrent_replacement,
        test_osu_irc_coexistence,
        test_multiple_irc_sessions,
        test_concurrent_close_exactly_once,
        test_heartbeat_timeout_cleanup,
    ]

    failures = 0
    for test in tests:
        try:
            test(env)
        except Exception as e:
            failures += 1
            print(f'FAIL - {test.__name__}: {e!r}')
        finally:
            # Ensure every test starts from a clean, fully-offline state
            env.close_all_sessions()

    if failures:
        print(f'\n{failures}/{len(tests)} tests failed.')
        return 1

    print(f'\nAll {len(tests)} tests passed.')
    return 0


if __name__ == '__main__':
    # os._exit: the reactor & executor threads would otherwise
    # keep the process alive after the tests have finished
    import os
    os._exit(main())
