"""Integration tests for the durable --store DIR capture/archive mode.

These launch the real ``normalizer.py`` front end as a subprocess (the same way
the acceptance harness does) and drive it over Unix JSON lines.
"""
import json
import os
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from normalizer import put, take

HERE = Path(__file__).resolve().parent
SERVER = HERE / 'normalizer.py'
PROJECT = HERE
SIZE_LIMIT = 96 * 1024


class StoreServer:
    def __init__(self, base, crash=None, worker=None, env=None, sock_name='svc.sock'):
        self.base = Path(base)
        self.base.mkdir(parents=True, exist_ok=True)
        self.store = self.base / 'store'
        self.store.mkdir(exist_ok=True)
        self.sock = self.base / sock_name
        self.crash = crash
        self.worker = worker
        self.env_extra = env or {}
        self.proc = None
        self.stderr_handle = None
        self.stderr_path = self.base / 'server.stderr.log'

    def start(self):
        try:
            self.sock.unlink()
        except FileNotFoundError:
            pass
        cmd = [sys.executable, '-B', str(SERVER), str(self.sock), '--store', str(self.store)]
        if self.crash:
            cmd += ['--crash-at', self.crash]
        if self.worker:
            cmd += ['--worker', str(self.worker)]
        env = dict(os.environ)
        env.update(self.env_extra)
        self.stderr_handle = self.stderr_path.open('wb')
        self.proc = subprocess.Popen(
            cmd, cwd=str(self.base), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=self.stderr_handle, env=env,
        )
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f'server exited rc={self.proc.returncode}: '
                    + self.stderr_path.read_text(errors='replace')[-2000:])
            readable, _, _ = select.select([self.proc.stdout], [], [], 0.2)
            if readable:
                line = self.proc.stdout.readline()
                if line == b'ready\n':
                    return self
                if line:
                    print(f'[server stdout] {line!r}', flush=True)
        self.stop()
        raise TimeoutError('store server did not become ready')

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        if self.proc is not None and self.proc.stdout is not None:
            try:
                self.proc.stdout.close()
            except OSError:
                pass
        if self.stderr_handle is not None:
            self.stderr_handle.close()
            self.stderr_handle = None

    def kill9_and_wait(self, timeout=10):
        self.proc.kill()
        self.proc.wait(timeout=timeout)
        return self.proc.returncode

    def wait_crash(self, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            rc = self.proc.poll()
            if rc is not None:
                return rc
            time.sleep(0.02)
        raise AssertionError('crash target did not die')

    def client(self, timeout=15):
        conn = socket.socket(socket.AF_UNIX)
        conn.settimeout(timeout)
        conn.connect(str(self.sock))
        return conn, conn.makefile('rwb')

    def exchange(self, message, timeout=15):
        conn, stream = self.client(timeout=timeout)
        try:
            put(stream, message)
            return take(stream)
        finally:
            stream.close()
            conn.close()

    def state(self):
        path = self.store / 'store.json'
        if not path.exists():
            return None
        return json.loads(path.read_text(encoding='utf-8'))

    def dir_size(self):
        total = 0
        for root, _dirs, names in os.walk(self.store):
            for name in names:
                total += (Path(root) / name).stat().st_size
        return total


def exchange(stream, message):
    put(stream, message)
    return take(stream)


def send_expect_death(stream, message):
    put(stream, message)
    try:
        take(stream)
    except EOFError:
        return
    raise AssertionError('expected the crashed server to close the connection')


class StoreProtocolTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='store-test-', dir='/tmp')
        self.base = Path(self._tmp.name)
        self.servers = []

    def tearDown(self):
        for server in self.servers:
            server.stop()
        self._tmp.cleanup()

    def server(self, **kwargs):
        server = StoreServer(self.base / f's{len(self.servers)}', **kwargs)
        server.start()
        self.servers.append(server)
        return server

    def test_capture_retry_conflict_gap_and_archive_cycle(self):
        srv = self.server()
        reply = srv.exchange({'capture': 1, 'raw': 15})
        self.assertEqual(reply, {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
        self.assertEqual(srv.exchange({'capture': 1, 'raw': 15}), reply)
        self.assertEqual(srv.exchange({'capture': 1, 'raw': 16}),
                         {'error': 'sequence conflict'})
        self.assertEqual(srv.exchange({'capture': 3, 'raw': 1}),
                         {'error': 'sequence gap'})
        for bad in (
            {'capture': 0, 'raw': 1},
            {'capture': 2 ** 31, 'raw': 1},
            {'capture': 1, 'raw': 1_000_001},
            {'capture': '1', 'raw': 1},
            {'capture': 1, 'raw': True},
            {'capture': 1},
            {'capture': 1, 'raw': 1, 'x': 2},
        ):
            self.assertEqual(srv.exchange(bad), {'error': 'invalid store request'}, bad)

        conn, st = srv.client()
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 1})
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 1})
        self.assertEqual(exchange(st, {'archive_page': [1, 1, 0, 32]}), {'rows': [reply]})
        self.assertEqual(exchange(st, {'archive_ack': [1, 1]}),
                         {'archived_through': 1})
        self.assertEqual(exchange(st, {'archive_ack': [1, 1]}),
                         {'archived_through': 1})
        self.assertEqual(exchange(st, {'archive_page': [1, 1, 0, 32]}),
                         {'error': 'unknown window'})
        self.assertEqual(exchange(st, {'capture': 1, 'raw': 15}),
                         {'error': 'already archived'})
        # Sequence continues after the archived prefix.
        self.assertEqual(exchange(st, {'capture': 2, 'raw': 5}),
                         {'seq': 2, 'raw': 5, 'revision': 1, 'corrected': 5})
        conn.close()

    def test_page_gap_incomplete_and_unknown_windows(self):
        srv = self.server()
        for n in range(1, 6):
            self.assertEqual(srv.exchange({'capture': n, 'raw': n})['seq'], n)
        conn, st = srv.client()
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 5})
        self.assertEqual(exchange(st, {'archive_page': [1, 5, 0, 2]}),
                         {'rows': [
                             {'seq': 1, 'raw': 1, 'revision': 1, 'corrected': 1},
                             {'seq': 2, 'raw': 2, 'revision': 1, 'corrected': 2},
                         ]})
        self.assertEqual(exchange(st, {'archive_page': [1, 5, 3, 1]}),
                         {'error': 'page gap'})
        self.assertEqual(exchange(st, {'archive_ack': [1, 5]}),
                         {'error': 'archive incomplete'})
        self.assertEqual(exchange(st, {'archive_page': [1, 5, 2, 2]}),
                         {'rows': [
                             {'seq': 3, 'raw': 3, 'revision': 1, 'corrected': 3},
                             {'seq': 4, 'raw': 4, 'revision': 1, 'corrected': 4},
                         ]})
        tail = exchange(st, {'archive_page': [1, 5, 4, 32]})
        self.assertEqual([r['seq'] for r in tail['rows']], [5])
        self.assertEqual(exchange(st, {'archive_ack': [1, 5]}),
                         {'archived_through': 5})
        self.assertEqual(exchange(st, {'archive_page': [9, 10, 8, 1]}),
                         {'error': 'unknown window'})
        conn.close()

    def test_capacity_boundary_and_reclamation(self):
        srv = self.server()
        for n in range(1, 513):
            reply = srv.exchange({'capture': n, 'raw': n % 1000})
            self.assertEqual(reply['seq'], n)
        self.assertLessEqual(srv.dir_size(), SIZE_LIMIT)
        self.assertEqual(srv.exchange({'capture': 513, 'raw': 1}),
                         {'error': 'store full'})
        self.assertEqual(srv.exchange({'capture': 514, 'raw': 1}),
                         {'error': 'sequence gap'})
        # The frozen window covers exactly the 512 held readings.
        conn, st = srv.client(timeout=60)
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 512})
        cursor = 0
        while cursor < 512:
            page = exchange(st, {'archive_page': [1, 512, cursor, 32]})
            rows = page['rows']
            self.assertTrue(rows)
            cursor = rows[-1]['seq']
        self.assertEqual(exchange(st, {'archive_ack': [1, 512]}),
                         {'archived_through': 512})
        conn.close()
        self.assertEqual(srv.state()['records'], [])
        # The whole capacity was reclaimed: another 512 sequences refill it.
        for n in range(513, 1025):
            reply = srv.exchange({'capture': n, 'raw': n % 1000})
            self.assertEqual(reply['seq'], n)
        self.assertLessEqual(srv.dir_size(), SIZE_LIMIT)
        self.assertEqual(srv.exchange({'capture': 1025, 'raw': 1}),
                         {'error': 'store full'})
        self.assertEqual(srv.exchange({'capture': 1026, 'raw': 1}),
                         {'error': 'sequence gap'})
        self.assertLessEqual(srv.dir_size(), SIZE_LIMIT)

    def test_restart_keeps_window_progress_and_receipts(self):
        srv = self.server()
        self.assertEqual(srv.exchange({'capture': 1, 'raw': 15}),
                         {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
        conn, st = srv.client()
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 1})
        self.assertEqual(exchange(st, {'archive_page': [1, 1, 0, 32]}),
                         {'rows': [{'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15}]})
        conn.close()
        srv.stop()

        # Restart on the SAME socket path and the SAME store directory.
        restarted = StoreServer(srv.base, sock_name=srv.sock.name)
        restarted.start()
        self.servers.append(restarted)
        self.assertEqual(restarted.exchange({'status': True})['revision'], 1,
                         'worker always restarts at revision 1')
        conn, st = restarted.client()
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 1},
                         'window survives restart and is not widened')
        self.assertEqual(exchange(st, {'archive_page': [1, 1, 0, 32]}),
                         {'rows': [{'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15}]})
        self.assertEqual(exchange(st, {'archive_ack': [1, 1]}),
                         {'archived_through': 1})
        conn.close()

    def test_crash_points_handoff(self):
        # capture:1:before -- the result is known but nothing is committed.
        crash_srv = self.server(crash='capture:1:before')
        conn, st = crash_srv.client()
        send_expect_death(st, {'capture': 1, 'raw': 20})
        rc = crash_srv.wait_crash()
        self.assertEqual(rc, -9)
        conn.close()
        state = crash_srv.state()
        self.assertTrue(state is None or state['records'] == [],
                        'the pre-commit crash persisted no record')
        # Restart, recalibrate, and commit sequence 1 on the new calibration.
        s3 = StoreServer(crash_srv.base)
        s3.start()
        self.servers.append(s3)
        self.assertEqual(s3.exchange({'revision': 2, 'gain': 2, 'bias': -3})['revision'], 2)
        self.assertEqual(s3.exchange({'capture': 1, 'raw': 20}),
                         {'seq': 1, 'raw': 20, 'revision': 2, 'corrected': 37})
        s3.stop()

        # capture:2:after -- the receipt is durable before the kill.
        crash4 = StoreServer(crash_srv.base, crash='capture:2:after')
        crash4.start()
        self.servers.append(crash4)
        self.assertEqual(crash4.exchange({'revision': 2, 'gain': 2, 'bias': -3})['revision'], 2)
        conn, st = crash4.client()
        send_expect_death(st, {'capture': 2, 'raw': 100})
        self.assertEqual(crash4.wait_crash(), -9)
        conn.close()
        state = crash4.state()
        self.assertEqual({r['n']: r for r in state['records']}[2],
                         {'n': 2, 'v': 100, 'r': 2, 'c': 197})

        # Restart under a different active calibration; the retry must return
        # the original revision-2 receipt.
        s5 = StoreServer(crash_srv.base)
        s5.start()
        self.servers.append(s5)
        self.assertEqual(s5.exchange({'revision': 3, 'gain': 1, 'bias': 1})['revision'], 3)
        self.assertEqual(s5.exchange({'capture': 2, 'raw': 100}),
                         {'seq': 2, 'raw': 100, 'revision': 2, 'corrected': 197})

        # ack:1:after crash, then duplicate ack after restart.
        conn, st = s5.client()
        self.assertEqual(exchange(st, {'archive_open': True}), {'from': 1, 'through': 2})
        self.assertEqual(exchange(st, {'archive_page': [1, 2, 0, 32]})['rows'] and 2, 2)
        conn.close()
        s5.stop()
        ack_crash = StoreServer(crash_srv.base, crash='ack:2:after')
        ack_crash.start()
        self.servers.append(ack_crash)
        conn, st = ack_crash.client()
        send_expect_death(st, {'archive_ack': [1, 2]})
        self.assertEqual(ack_crash.wait_crash(), -9)
        conn.close()
        self.assertEqual(ack_crash.state()['archived_through'], 2)

        s7 = StoreServer(crash_srv.base)
        s7.start()
        self.servers.append(s7)
        self.assertEqual(s7.exchange({'archive_ack': [1, 2]}),
                         {'archived_through': 2})
        conn, st = s7.client()
        self.assertEqual(exchange(st, {'archive_page': [1, 2, 0, 32]}),
                         {'error': 'unknown window'})
        conn.close()

    def test_original_raw_status_and_reserve_still_work_in_store_mode(self):
        control = self.base / 'trial-control'
        control.mkdir()
        srv = self.server(worker=HERE / 'trial_worker.py',
                          env={'TRIAL_CONTROL_DIR': str(control)})
        conn, st = srv.client()
        status = exchange(st, {'status': True})
        self.assertEqual(status['revision'], 1)
        self.assertEqual(exchange(st, {'raw': 15}), {**status, 'corrected': 15})

        # Start a checked rev-2 trial; the candidate parks before ready until go.
        trial_result = {}

        def run_trial():
            try:
                trial_result['reply'] = exchange(
                    st, {'revision': 2, 'gain': 2, 'bias': -3,
                         'checks': [[15, 27]]})
            except Exception as exc:  # noqa: BLE001
                trial_result['error'] = repr(exc)

        holder = threading.Thread(target=run_trial, daemon=True)
        holder.start()
        time.sleep(0.5)

        # A reservation registers against the in-progress trial exactly as in
        # the non-store mode.
        rconn, rst = srv.client()
        self.assertEqual(exchange(rst, {'reserve': 1, 'revision': 2}),
                         {'reserved': 1, 'revision': 2})

        (control / 'go').touch()
        holder.join(timeout=8)
        self.assertFalse(holder.is_alive())
        self.assertNotIn('error', trial_result, trial_result)
        self.assertEqual(trial_result['reply']['revision'], 2)
        self.assertTrue(trial_result['reply']['worker_pid'] > 0)
        conn.close()

        # The reserved row is processed by the promoted candidate worker.
        first = exchange(rst, {'raw': 15})
        self.assertEqual(first['revision'], 2)
        self.assertEqual(first['corrected'], 27)
        rconn.close()
        self.assertEqual(srv.exchange({'status': True})['revision'], 2)


if __name__ == '__main__':
    unittest.main(verbosity=2)
