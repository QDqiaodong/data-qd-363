"""Integration tests for the --vault A B C removable-medium window archive.

These launch the real ``normalizer.py`` front end as subprocesses (a source
front end with --store and --vault, and independent reviewer front ends with
only --vault) and drive them over Unix JSON lines, following the acceptance
flow: degraded transfer with two media, upgrade to protected with a third
blank medium, single-disk swaps, the ack crash handoff and reading the whole
window back while losing one medium at a time.
"""
import json
import os
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from normalizer import put, take

HERE = Path(__file__).resolve().parent
SERVER = HERE / 'normalizer.py'
VAULT_LIMIT = 6 * 1024
FULL_WINDOW = 512

# A calibration worker whose corrected results overflow the medium's signed
# 64-bit integer range, used for the "vault unsupported" matrix row.
BIG_WORKER = '''\
import json, socket, sys
fd = int(sys.argv[1])
revision = int(sys.argv[2])
endpoint = socket.socket(fileno=fd)
stream = endpoint.makefile('rwb')
stream.write((json.dumps({'ready': revision}) + '\\n').encode())
stream.flush()
while True:
    line = stream.readline()
    if not line:
        break
    request = json.loads(line)
    stream.write((json.dumps({'corrected': 2 ** 70}) + '\\n').encode())
    stream.flush()
'''


class FrontEnd:
    """One normalizer.py subprocess with optional --store/--vault wiring."""

    def __init__(self, base, store=False, vault=None, crash=None, worker=None):
        self.base = Path(base)
        self.base.mkdir(parents=True, exist_ok=True)
        self.store = self.base / 'store' if store else None
        if self.store is not None:
            self.store.mkdir(exist_ok=True)
        self.vault = vault
        self.crash = crash
        self.worker = worker
        self.sock = self.base / 'svc.sock'
        self.proc = None
        self.stderr_handle = None
        self.stderr_path = self.base / 'server.stderr.log'

    def start(self):
        try:
            self.sock.unlink()
        except FileNotFoundError:
            pass
        cmd = [sys.executable, '-B', str(SERVER), str(self.sock)]
        if self.store is not None:
            cmd += ['--store', str(self.store)]
        if self.vault is not None:
            cmd += ['--vault'] + [str(path) for path in self.vault]
        if self.crash:
            cmd += ['--crash-at', self.crash]
        if self.worker:
            cmd += ['--worker', str(self.worker)]
        self.stderr_handle = self.stderr_path.open('wb')
        self.proc = subprocess.Popen(
            cmd, cwd=str(self.base), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=self.stderr_handle)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f'front end exited rc={self.proc.returncode}: '
                    + self.stderr_path.read_text(errors='replace')[-2000:])
            readable, _, _ = select.select([self.proc.stdout], [], [], 0.2)
            if readable:
                line = self.proc.stdout.readline()
                if line == b'ready\n':
                    return self
                if line:
                    print(f'[front end stdout] {line!r}', flush=True)
        self.stop()
        raise TimeoutError('front end did not become ready')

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


def exchange(stream, message):
    put(stream, message)
    return take(stream)


def dir_size(path):
    total = 0
    for root, _dirs, names in os.walk(path):
        for name in names:
            total += (Path(root) / name).stat().st_size
    return total


def read_window(frontend, first, through, cursor=None, page=32):
    """Page a whole window through vault_page, from any starting cursor."""
    rows = []
    after = first - 1 if cursor is None else cursor
    while after < through:
        reply = frontend.exchange({'vault_page': [first, through, after, page]})
        assert 'rows' in reply, reply
        rows.extend(reply['rows'])
        if not reply['rows']:
            break
        after = reply['rows'][-1]['seq']
    return rows


class VaultTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='vault-test-', dir='/tmp')
        self.base = Path(self._tmp.name)
        self.vault_dirs = [self.base / f'medium-{letter}' for letter in 'abc']
        self.servers = []
        self.counter = 0

    def tearDown(self):
        for server in self.servers:
            server.stop()
        self._tmp.cleanup()

    def frontend(self, store=False, vault=True, crash=None, worker=None):
        self.counter += 1
        server = FrontEnd(
            self.base / f'fe{self.counter}', store=store,
            vault=self.vault_dirs if vault else None,
            crash=crash, worker=worker)
        server.start()
        self.servers.append(server)
        return server

    def restart(self, server, crash=None):
        """A new front-end process on the SAME store directory and socket."""
        restarted = FrontEnd(
            server.base, store=server.store is not None,
            vault=self.vault_dirs, crash=crash)
        restarted.start()
        self.servers.append(restarted)
        return restarted

    def attach(self, *indexes):
        for index in indexes:
            self.vault_dirs[index].mkdir(parents=True, exist_ok=True)

    def fill_window(self, server, count=FULL_WINDOW, recalibrate_at=None):
        """Capture seq 1..count; optionally switch calibration mid-window."""
        expected = []
        for n in range(1, count + 1):
            if recalibrate_at is not None and n == recalibrate_at:
                reply = server.exchange({'revision': 2, 'gain': 2, 'bias': -3})
                self.assertEqual(reply['revision'], 2)
            raw = (n * 37) % 2000 - 1000
            reply = server.exchange({'capture': n, 'raw': raw})
            self.assertEqual(reply['seq'], n)
            expected.append(reply)
        return expected

    def deliver_window(self, server, first, through):
        cursor = first - 1
        while cursor < through:
            page = server.exchange(
                {'archive_page': [first, through, cursor, 32]})
            self.assertTrue(page['rows'])
            cursor = page['rows'][-1]['seq']

    def assert_window_rows(self, rows, expected):
        self.assertEqual([row['seq'] for row in rows],
                         [row['seq'] for row in expected])
        self.assertEqual(rows, expected)

    # ---- acceptance flow -----------------------------------------------------

    def test_acceptance_degraded_protected_crash_and_disk_loss(self):
        # A full 512-record window with a mid-window calibration change so the
        # archived receipts mix revisions and corrected values.
        self.attach(0, 1)  # the third medium stays absent
        source = self.frontend(store=True)
        expected = self.fill_window(source, recalibrate_at=257)
        conn, st = source.client()
        self.assertEqual(exchange(st, {'archive_open': True}),
                         {'from': 1, 'through': FULL_WINDOW})

        # Transfer with only two usable media delivers the complete window.
        self.assertEqual(exchange(st, {'archive_vault': [1, FULL_WINDOW]}),
                         {'vault': 'degraded'})
        for index in (0, 1):
            self.assertLessEqual(dir_size(self.vault_dirs[index]), VAULT_LIMIT)

        # The transfer is not a page delivery of the original archive.
        self.assertEqual(
            exchange(st, {'archive_page': [1, FULL_WINDOW, 0, 32]})['rows'],
            expected[:32])
        self.assertEqual(
            exchange(st, {'archive_page': [1, FULL_WINDOW, 100, 1]}),
            {'error': 'page gap'})

        # An independent reviewer front end (only --vault, third directory
        # still absent) pages the whole window from an arbitrary cursor.
        reviewer = self.frontend()
        tail = read_window(reviewer, 1, FULL_WINDOW, cursor=300, page=32)
        self.assertEqual(tail, expected[300:])
        self.assert_window_rows(read_window(reviewer, 1, FULL_WINDOW), expected)

        # The original archive_ack still refuses and the quota stays full.
        self.assertEqual(exchange(st, {'archive_ack': [1, FULL_WINDOW]}),
                         {'error': 'archive incomplete'})
        self.deliver_window(source, 1, FULL_WINDOW)
        self.assertEqual(exchange(st, {'archive_ack': [1, FULL_WINDOW]}),
                         {'error': 'vault unprotected'})
        self.assertEqual(source.exchange({'capture': 513, 'raw': 1}),
                         {'error': 'store full'})
        conn.close()
        reviewer.stop()
        source.stop()

        # Attach the third blank medium and resend the same window.
        self.attach(2)
        source = self.restart(source)
        self.assertEqual(source.exchange({'archive_vault': [1, FULL_WINDOW]}),
                         {'vault': 'protected'})
        for directory in self.vault_dirs:
            self.assertLessEqual(dir_size(directory), VAULT_LIMIT)
        # A resend is idempotent: the media footprint does not grow.
        footprint = [dir_size(directory) for directory in self.vault_dirs]
        self.assertEqual(source.exchange({'archive_vault': [1, FULL_WINDOW]}),
                         {'vault': 'protected'})
        self.assertEqual(footprint,
                         [dir_size(directory) for directory in self.vault_dirs])

        # Swap any one medium for a same-path blank disk: the other two still
        # rebuild every page, and this confirmation must still refuse.
        spared = self.base / 'spared'
        self.vault_dirs[1].rename(spared)
        self.vault_dirs[1].mkdir()
        reviewer = self.frontend()
        self.assert_window_rows(read_window(reviewer, 1, FULL_WINDOW), expected)
        self.assertEqual(source.exchange({'archive_ack': [1, FULL_WINDOW]}),
                         {'error': 'vault unprotected'})
        reviewer.stop()

        # Restore the original disk; the ack now commits but the source front
        # end is force-stopped before its reply goes out.
        self.vault_dirs[1].rmdir()
        spared.rename(self.vault_dirs[1])
        source.stop()
        crashing = self.restart(source, crash=f'ack:{FULL_WINDOW}:after')
        conn, st = crashing.client()
        put(st, {'archive_ack': [1, FULL_WINDOW]})
        self.assertRaises(EOFError, take, st)
        self.assertEqual(crashing.wait_crash(), -9)
        conn.close()

        # After the restart the repeated confirmation releases the quota once.
        source = self.restart(crashing)
        self.assertEqual(source.exchange({'archive_ack': [1, FULL_WINDOW]}),
                         {'archived_through': FULL_WINDOW})
        self.assertEqual(source.exchange({'archive_ack': [1, FULL_WINDOW]}),
                         {'archived_through': FULL_WINDOW})
        for n in range(FULL_WINDOW + 1, 2 * FULL_WINDOW + 1):
            self.assertEqual(
                source.exchange({'capture': n, 'raw': 1})['seq'], n)
        self.assertEqual(source.exchange({'capture': 2 * FULL_WINDOW + 1, 'raw': 1}),
                         {'error': 'store full'})
        self.assertEqual(source.exchange({'capture': 1, 'raw': 1}),
                         {'error': 'already archived'})
        source.stop()

        # With the source front end stopped, lose each medium in turn and read
        # the whole window back from an independent reviewer.
        for lost in range(3):
            spared = self.base / f'lost-{lost}'
            self.vault_dirs[lost].rename(spared)
            try:
                reviewer = self.frontend()
                self.assert_window_rows(
                    read_window(reviewer, 1, FULL_WINDOW), expected)
                reviewer.stop()
                self.servers.remove(reviewer)
            finally:
                spared.rename(self.vault_dirs[lost])

    def test_degraded_pairs_cover_every_medium_choice(self):
        # Any two of the three media deliver and rebuild the complete window.
        for missing in range(3):
            self.attach(*[index for index in range(3) if index != missing])
            source = self.frontend(store=True)
            expected = self.fill_window(source, count=8)
            source.exchange({'archive_open': True})
            self.assertEqual(source.exchange({'archive_vault': [1, 8]}),
                             {'vault': 'degraded'})
            reviewer = self.frontend()
            self.assert_window_rows(read_window(reviewer, 1, 8), expected)
            reviewer.stop()
            source.stop()
            self.servers.clear()
            for index in range(3):
                shutil.rmtree(self.vault_dirs[index], ignore_errors=True)

    # ---- request validation ----------------------------------------------------

    def test_invalid_vault_requests(self):
        self.attach(0, 1, 2)
        source = self.frontend(store=True)
        self.assertEqual(source.exchange({'capture': 1, 'raw': 5})['seq'], 1)
        source.exchange({'archive_open': True})
        for bad in (
            {'archive_vault': [1]},
            {'archive_vault': [1, 2, 3]},
            {'archive_vault': '12'},
            {'archive_vault': [0, 1]},
            {'archive_vault': [2, 1]},
            {'archive_vault': [1, 2 ** 31]},
            {'archive_vault': [1, True]},
            {'archive_vault': [1, 1], 'extra': 1},
            {'archive_vault': None},
            {'vault_page': [1, 1, 0]},
            {'vault_page': [1, 1, 0, 1, 2]},
            {'vault_page': [1, 1, 0, 0]},
            {'vault_page': [1, 1, 0, 33]},
            {'vault_page': [1, 1, -1, 1]},
            {'vault_page': [1, 1, 2, 1]},
            {'vault_page': [1, 1, 0, '1']},
            {'vault_page': [1, 1, 0, 1], 'extra': 1},
        ):
            self.assertEqual(source.exchange(bad),
                             {'error': 'invalid vault request'}, bad)
        reviewer = self.frontend()
        self.assertEqual(reviewer.exchange({'vault_page': [1, 1, 0, 'x']}),
                         {'error': 'invalid vault request'})

    def test_unknown_window_and_vault_mismatch(self):
        self.attach(0, 1, 2)
        source = self.frontend(store=True)
        # No open window at all.
        self.assertEqual(source.exchange({'archive_vault': [1, 1]}),
                         {'error': 'unknown window'})
        reviewer = self.frontend()
        self.assertEqual(reviewer.exchange({'archive_vault': [1, 1]}),
                         {'error': 'unknown window'})
        self.assertEqual(reviewer.exchange({'vault_page': [1, 1, 0, 1]}),
                         {'error': 'unknown window'})

        expected = self.fill_window(source, count=4)
        source.exchange({'archive_open': True})
        self.assertEqual(source.exchange({'archive_vault': [2, 4]}),
                         {'error': 'unknown window'})
        self.assertEqual(source.exchange({'archive_vault': [1, 4]}),
                         {'vault': 'protected'})
        # The reviewer answers this window but no other.
        self.assertEqual(reviewer.exchange({'vault_page': [2, 4, 1, 1]}),
                         {'error': 'unknown window'})
        self.assertEqual(reviewer.exchange({'vault_page': [1, 4, 0, 32]})['rows'],
                         expected)
        # A vault-only front end never has a source window to transfer.
        self.assertEqual(reviewer.exchange({'archive_vault': [1, 4]}),
                         {'error': 'unknown window'})

        # Confirm the window, then open the next one: the media are still
        # bound to the archived window and must not be mixed into the new one.
        self.deliver_window(source, 1, 4)
        self.assertEqual(source.exchange({'archive_ack': [1, 4]}),
                         {'archived_through': 4})
        self.fill_window_continuing(source, 5, 8)
        source.exchange({'archive_open': True})
        self.assertEqual(source.exchange({'archive_vault': [5, 8]}),
                         {'error': 'vault mismatch'})
        # The mismatch left the new window and the old media untouched.
        self.assertEqual(reviewer.exchange({'vault_page': [1, 4, 0, 32]})['rows'],
                         expected)
        # Blank media accept the new window.
        for directory in self.vault_dirs:
            shutil.rmtree(directory)
            directory.mkdir()
        self.assertEqual(source.exchange({'archive_vault': [5, 8]}),
                         {'vault': 'protected'})

    def fill_window_continuing(self, server, first, last):
        for n in range(first, last + 1):
            self.assertEqual(
                server.exchange({'capture': n, 'raw': n})['seq'], n)

    # ---- media failure matrix ----------------------------------------------------

    def test_vault_unavailable_and_unsupported(self):
        self.attach(0)  # only one usable medium
        source = self.frontend(store=True)
        self.fill_window(source, count=4)
        source.exchange({'archive_open': True})
        self.assertEqual(source.exchange({'archive_vault': [1, 4]}),
                         {'error': 'vault unavailable'})
        self.attach(1)
        self.assertEqual(source.exchange({'archive_vault': [1, 4]}),
                         {'vault': 'degraded'})
        # A lone medium cannot serve the reviewer either.
        for directory in (self.vault_dirs[0],):
            shutil.rmtree(directory)
            directory.mkdir()
        reviewer = self.frontend()
        self.assertEqual(reviewer.exchange({'vault_page': [1, 4, 0, 1]}),
                         {'error': 'vault unavailable'})
        reviewer.stop()

        # Two media holding the same shard cannot rebuild the window.
        shutil.copy(self.vault_dirs[1] / 'vault.dat',
                    self.vault_dirs[0] / 'vault.dat')
        reviewer = self.frontend()
        self.assertEqual(reviewer.exchange({'vault_page': [1, 4, 0, 1]}),
                         {'error': 'vault unavailable'})
        reviewer.stop()
        self.assertEqual(source.exchange({'archive_ack': [1, 4]}),
                         {'error': 'archive incomplete'})
        self.deliver_window(source, 1, 4)
        self.assertEqual(source.exchange({'archive_ack': [1, 4]}),
                         {'error': 'vault unprotected'})

    def test_vault_unsupported_window(self):
        worker = self.base / 'big_worker.py'
        worker.write_text(BIG_WORKER)
        self.attach(0, 1, 2)
        source = self.frontend(store=True, worker=worker)
        reply = source.exchange({'capture': 1, 'raw': 15})
        self.assertEqual(reply['corrected'], 2 ** 70)
        # The old capture value behavior is unchanged by the vault.
        self.assertEqual(source.exchange({'capture': 1, 'raw': 15}), reply)
        source.exchange({'archive_open': True})
        self.assertEqual(source.exchange({'archive_vault': [1, 1]}),
                         {'error': 'vault unsupported'})
        # Media and source window are untouched by the refused transfer.
        for directory in self.vault_dirs:
            self.assertEqual(dir_size(directory), 0)
        self.assertEqual(source.exchange({'archive_open': True}),
                         {'from': 1, 'through': 1})
        self.assertEqual(
            source.exchange({'archive_page': [1, 1, 0, 32]}),
            {'rows': [reply]})
        self.deliver_window(source, 1, 1)
        self.assertEqual(source.exchange({'archive_ack': [1, 1]}),
                         {'error': 'vault unprotected'})

    def test_resume_after_torn_medium_and_blank_swap(self):
        self.attach(0, 1, 2)
        source = self.frontend(store=True)
        expected = self.fill_window(source, count=16)
        source.exchange({'archive_open': True})
        self.assertEqual(source.exchange({'archive_vault': [1, 16]}),
                         {'vault': 'protected'})

        # A torn image (as a SIGKILL mid-write would leave) is rewritten by
        # the next transfer of the same window.
        damaged = self.vault_dirs[0] / 'vault.dat'
        damaged.write_bytes(damaged.read_bytes()[:100])
        self.assertEqual(source.exchange({'archive_vault': [1, 16]}),
                         {'vault': 'protected'})
        reviewer = self.frontend()
        self.assert_window_rows(read_window(reviewer, 1, 16), expected)
        reviewer.stop()

        # A same-path blank replacement is filled in by the resend as well.
        shutil.rmtree(self.vault_dirs[2])
        self.vault_dirs[2].mkdir()
        self.assertEqual(source.exchange({'archive_vault': [1, 16]}),
                         {'vault': 'protected'})
        reviewer = self.frontend()
        self.assert_window_rows(read_window(reviewer, 1, 16), expected)
        reviewer.stop()

        # A bit-flipped but well-framed image fails the protection check
        # until the transfer repairs it.
        image = bytearray((self.vault_dirs[1] / 'vault.dat').read_bytes())
        image[-1] ^= 0xFF
        (self.vault_dirs[1] / 'vault.dat').write_bytes(bytes(image))
        self.deliver_window(source, 1, 16)
        self.assertEqual(source.exchange({'archive_ack': [1, 16]}),
                         {'error': 'vault unprotected'})
        self.assertEqual(source.exchange({'archive_vault': [1, 16]}),
                         {'vault': 'protected'})
        self.assertEqual(source.exchange({'archive_ack': [1, 16]}),
                         {'archived_through': 16})

    def test_vault_page_cursor_and_empty_tail(self):
        self.attach(0, 1, 2)
        source = self.frontend(store=True)
        expected = self.fill_window(source, count=10)
        source.exchange({'archive_open': True})
        source.exchange({'archive_vault': [1, 10]})
        reviewer = self.frontend()
        # Any legal cursor works, including the window edges and the empty tail.
        self.assertEqual(reviewer.exchange({'vault_page': [1, 10, 9, 32]}),
                         {'rows': [expected[9]]})
        self.assertEqual(reviewer.exchange({'vault_page': [1, 10, 10, 32]}),
                         {'rows': []})
        self.assertEqual(reviewer.exchange({'vault_page': [1, 10, 0, 3]}),
                         {'rows': expected[:3]})
        self.assertEqual(reviewer.exchange({'vault_page': [1, 10, 3, 32]}),
                         {'rows': expected[3:]})
        # The source front end answers vault_page from the media as well.
        self.assertEqual(source.exchange({'vault_page': [1, 10, 0, 32]}),
                         {'rows': expected})

    def test_service_starts_with_missing_vault_dirs(self):
        # No medium directories exist at all; the service still starts and
        # reports the media as unavailable rather than failing.
        source = self.frontend(store=True)
        self.fill_window(source, count=3)
        source.exchange({'archive_open': True})
        self.assertEqual(source.exchange({'archive_vault': [1, 3]}),
                         {'error': 'vault unavailable'})
        reviewer = self.frontend()
        self.assertEqual(reviewer.exchange({'vault_page': [1, 3, 0, 1]}),
                         {'error': 'unknown window'})

    def test_original_commands_unaffected_by_vault(self):
        self.attach(0, 1, 2)
        source = self.frontend(store=True)
        status = source.exchange({'status': True})
        self.assertEqual(status['revision'], 1)
        self.assertEqual(source.exchange({'raw': 15}),
                         {**status, 'corrected': 15})
        self.assertEqual(source.exchange({'capture': 1, 'raw': 15}),
                         {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})


if __name__ == '__main__':
    unittest.main(verbosity=2)
