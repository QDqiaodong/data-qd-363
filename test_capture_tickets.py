"""Integration tests for the revocable ``capture_start`` ticket protocol.

These launch the real ``normalizer.py`` front end over Unix JSON lines and drive
the exact withdrawal/replacement scenario from the task specification, using
``ticket_pause_worker.py`` to park a worker on a half reply.
"""
import json
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from test_store import StoreServer, exchange

HERE = Path(__file__).resolve().parent
PAUSE_WORKER = HERE / 'ticket_pause_worker.py'


def wait_marker(control_dir, raw, timeout=10):
    marker = Path(control_dir) / f'stalled_{raw}.marker'
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if marker.exists():
            return marker.read_text().strip()
        time.sleep(0.01)
    raise AssertionError(f'timed out waiting for stall marker for raw {raw}')


def wait_log_line(control_dir, needle, timeout=8):
    log = Path(control_dir) / 'computed.log'
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if log.exists() and needle in log.read_text():
            return log.read_text()
        time.sleep(0.02)
    raise AssertionError(f'computed.log never contained {needle!r}: '
                         + (log.read_text() if log.exists() else '<missing>'))


def pause_worker_pids(server):
    out = subprocess.run(['ps', '-eo', 'pid=,ppid=,args='],
                         capture_output=True, text=True, check=True).stdout
    pids = []
    for line in out.splitlines():
        parts = line.split(None, 2)
        if len(parts) == 3 and int(parts[1]) == server.proc.pid \
                and 'ticket_pause_worker.py' in parts[2]:
            pids.append(int(parts[0]))
    return pids


def poll_ticket(stream, ticket, timeout=12):
    deadline = time.monotonic() + timeout
    reply = None
    while time.monotonic() < deadline:
        reply = exchange(stream, {'capture_result': ticket})
        if reply != {'pending': True}:
            return reply
        time.sleep(0.05)
    raise AssertionError(f'ticket {ticket} stayed pending: {reply}')


class TicketProtocolTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='ticket-test-', dir='/tmp')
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

    def test_validation_and_unknown_tickets(self):
        srv = self.server()
        bad_starts = [
            {'capture_start': [1]},
            {'capture_start': [1, 1, 1]},
            {'capture_start': 'x'},
            {'capture_start': None},
            {'capture_start': [0, 1]},
            {'capture_start': [2 ** 31, 1]},
            {'capture_start': [1, -1_000_001]},
            {'capture_start': [1, 1_000_001]},
            {'capture_start': ['1', 1]},
            {'capture_start': [1, True]},
            {'capture_start': [True, 1]},
            {'capture_start': [1.5, 1]},
            {'capture_start': [1, 1], 'x': 2},
            {'capture_start': {}},
        ]
        for message in bad_starts:
            self.assertEqual(srv.exchange(message),
                             {'error': 'invalid store request'}, message)
        for message in (
            {'capture_result': 0}, {'capture_result': -1},
            {'capture_result': '1'}, {'capture_result': True},
            {'capture_result': 1.0}, {'capture_result': 1, 'x': 1},
            {'capture_cancel': 0}, {'capture_cancel': -3},
            {'capture_cancel': 't'}, {'capture_cancel': 1, 'x': 1},
        ):
            self.assertEqual(srv.exchange(message),
                             {'error': 'invalid store request'}, message)
        self.assertEqual(srv.exchange({'capture_result': 42}),
                         {'error': 'unknown capture'})
        self.assertEqual(srv.exchange({'capture_cancel': 42}),
                         {'error': 'unknown capture'})

    def test_fast_lifecycle_retention_and_finished_cancel(self):
        srv = self.server()
        self.assertEqual(srv.exchange({'capture_start': [1, 15]}),
                         {'started': 1})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 1),
                             {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
            self.assertEqual(exchange(stream, {'capture_cancel': 1}),
                             {'error': 'capture finished'})
            self.assertEqual(exchange(stream, {'capture_result': 1}),
                             {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
        finally:
            stream.close()
            conn.close()

        # A newer ticket replaces the retained slot; the old id is unknown.
        self.assertEqual(srv.exchange({'capture_start': [2, 16]}),
                         {'started': 2})
        self.assertEqual(srv.exchange({'capture_result': 1}),
                         {'error': 'unknown capture'})
        self.assertEqual(srv.exchange({'capture_cancel': 1}),
                         {'error': 'unknown capture'})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 2),
                             {'seq': 2, 'raw': 16, 'revision': 1, 'corrected': 16})
            self.assertEqual(exchange(stream, {'capture_cancel': 2}),
                             {'error': 'capture finished'})
        finally:
            stream.close()
            conn.close()

    def test_shared_sequence_rules_and_archive(self):
        srv = self.server()
        self.assertEqual(srv.exchange({'capture_start': [3, 1]}),
                         {'error': 'sequence gap'})
        self.assertEqual(srv.exchange({'capture_start': [1, 15]}),
                         {'started': 1})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 1),
                             {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
            # The start command applies the capture shortcut rules too.
            self.assertEqual(exchange(stream, {'capture_start': [1, 15]}),
                             {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
            self.assertEqual(exchange(stream, {'capture_start': [1, 16]}),
                             {'error': 'sequence conflict'})
            self.assertEqual(exchange(stream, {'archive_open': True}),
                             {'from': 1, 'through': 1})
            self.assertEqual(exchange(stream, {'archive_page': [1, 1, 0, 32]}),
                             {'rows': [{'seq': 1, 'raw': 15, 'revision': 1,
                                        'corrected': 15}]})
            self.assertEqual(exchange(stream, {'archive_ack': [1, 1]}),
                             {'archived_through': 1})
        finally:
            stream.close()
            conn.close()
        self.assertEqual(srv.exchange({'capture_start': [1, 15]}),
                         {'error': 'already archived'})

    def test_restart_reconciles_committed_ticket_via_capture(self):
        srv = self.server()
        self.assertEqual(srv.exchange({'capture_start': [1, 15]}),
                         {'started': 1})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 1),
                             {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})
        finally:
            stream.close()
            conn.close()
        srv.stop()

        restarted = StoreServer(srv.base, sock_name=srv.sock.name)
        restarted.start()
        self.servers.append(restarted)
        self.assertEqual(restarted.exchange({'capture_result': 1}),
                         {'error': 'unknown capture'})
        self.assertEqual(restarted.exchange({'capture_cancel': 1}),
                         {'error': 'unknown capture'})
        # The durable receipt is reconciled through the original capture retry.
        self.assertEqual(restarted.exchange({'capture': 1, 'raw': 15}),
                         {'seq': 1, 'raw': 15, 'revision': 1, 'corrected': 15})

    def test_worker_failure_marks_ticket_failed_and_reuses_sequence(self):
        control = self.base / 'ctrl-fail'
        control.mkdir()
        (control / 'exit_first').touch()
        srv = self.server(worker=PAUSE_WORKER,
                          env={'TICKET_CONTROL_DIR': str(control)})
        self.assertEqual(srv.exchange({'capture_start': [1, 7]}),
                         {'started': 1})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 1),
                             {'error': 'worker unavailable'})
            self.assertEqual(exchange(stream, {'capture_cancel': 1}),
                             {'error': 'capture finished'})
            self.assertEqual(exchange(stream, {'capture_result': 1}),
                             {'error': 'worker unavailable'})
        finally:
            stream.close()
            conn.close()
        # The one-shot fault was consumed by the ticket's private worker; the
        # active worker still serves the reusable sequence.
        deadline = time.monotonic() + 5
        while (control / 'exit_first').exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertFalse((control / 'exit_first').exists())
        self.assertEqual(srv.exchange({'capture': 1, 'raw': 8}),
                         {'seq': 1, 'raw': 8, 'revision': 1, 'corrected': 8})


class TicketScenarioTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='ticket-scn-', dir='/tmp')
        self.base = Path(self._tmp.name)
        self.servers = []

    def tearDown(self):
        for server in self.servers:
            server.stop()
        self._tmp.cleanup()

    def test_withdraw_half_reply_replace_same_seq_and_keep_batch_worker(self):
        scenario = self.base / 'scenario'
        control = scenario / 'ctrl'
        control.mkdir(parents=True)
        srv = StoreServer(
            scenario, worker=PAUSE_WORKER,
            env={'TICKET_CONTROL_DIR': str(control), 'TICKET_GATE_READY': '1'})
        srv.start()
        self.servers.append(srv)

        # --- Verified rev-2 calibration with a registered two-row batch -------
        op_conn, op_st = srv.client(timeout=30)
        trial_box = {}

        def run_trial():
            try:
                trial_box['reply'] = exchange(
                    op_st, {'revision': 2, 'gain': 2, 'bias': -3,
                            'checks': [[15, 27]]})
            except Exception as exc:  # noqa: BLE001
                trial_box['error'] = repr(exc)

        trial_thread = threading.Thread(target=run_trial, daemon=True)
        trial_thread.start()
        time.sleep(0.7)  # candidate is parked at the ready gate
        batch_conn, batch_st = srv.client(timeout=30)
        self.assertEqual(exchange(batch_st, {'reserve': 2, 'revision': 2}),
                         {'reserved': 2, 'revision': 2})
        (control / 'go').touch()
        trial_thread.join(timeout=8)
        self.assertNotIn('error', trial_box, trial_box)
        promoted = trial_box['reply']
        self.assertEqual(promoted['revision'], 2)
        p2 = promoted['worker_pid']
        self.assertGreater(p2, 0)
        self.assertEqual(exchange(batch_st, {'raw': 15}),
                         {'revision': 2, 'worker_pid': p2, 'corrected': 27})
        # The baseline rev-1 worker retired once the batch pinned to rev-2.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and len(pause_worker_pids(srv)) != 1:
            time.sleep(0.02)
        self.assertEqual(pause_worker_pids(srv), [p2])

        # --- Revocable capture stalls on a half reply --------------------------
        wrong, right = 777, 888
        (control / f'pause_{wrong}.half').touch()
        cap_conn, cap_st = srv.client(timeout=30)
        started = exchange(cap_st, {'capture_start': [1, wrong]})
        self.assertEqual(started, {'started': 1})
        stall_marker = wait_marker(control, wrong)
        stall_pid = int(stall_marker.split()[0])
        self.assertEqual(stall_marker.split()[1], '2')
        children = pause_worker_pids(srv)
        self.assertEqual(set(children), {p2, stall_pid}, children)
        time.sleep(0.1)

        # Single-ticket gate, calibration-update gate and status liveness.
        self.assertEqual(srv.exchange({'capture_start': [1, 1]}),
                         {'error': 'capture busy'})
        self.assertEqual(srv.exchange({'revision': 3, 'gain': 1, 'bias': 1}),
                         {'error': 'capture busy'})
        started_at = time.monotonic()
        self.assertEqual(srv.exchange({'status': True}),
                         {'revision': 2, 'worker_pid': p2})
        self.assertLess(time.monotonic() - started_at, 0.4)

        # --- Cancel wins within one second -------------------------------------
        t0 = time.monotonic()
        cancel = exchange(cap_st, {'capture_cancel': 1})
        cancel_dt = time.monotonic() - t0
        self.assertEqual(cancel, {'cancelled': 1})
        self.assertLess(cancel_dt, 1.0)
        self.assertEqual(exchange(cap_st, {'capture_cancel': 1}),
                         {'cancelled': 1})
        self.assertEqual(exchange(cap_st, {'capture_result': 1}),
                         {'error': 'capture cancelled'})
        # The old computation is still winding down, so a new start is busy.
        self.assertEqual(srv.exchange({'capture_start': [1, 1]}),
                         {'error': 'capture busy'})

        # --- Same sequence replaced via plain capture while still stalled --------
        repl_conn, repl_st = srv.client(timeout=30)
        t0 = time.monotonic()
        replacement = exchange(repl_st, {'capture': 1, 'raw': right})
        repl_dt = time.monotonic() - t0
        expected_receipt = {'seq': 1, 'raw': right, 'revision': 2, 'corrected': 1773}
        self.assertEqual(replacement, expected_receipt)
        self.assertLess(repl_dt, 1.0)
        self.assertFalse((control / f'release_{wrong}').exists())
        repl_conn.close()

        # --- Release the half reply; the discarded ticket worker drains --------
        (control / f'release_{wrong}').touch()
        wait_log_line(control, f' 2 {wrong} ')
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and len(pause_worker_pids(srv)) > 1:
            time.sleep(0.02)
        self.assertEqual(pause_worker_pids(srv), [p2])
        cap_conn.close()

        # --- The batch's last row stays on the first-row worker -----------------
        self.assertEqual(exchange(batch_st, {'raw': 20}),
                         {'revision': 2, 'worker_pid': p2, 'corrected': 37})
        batch_conn.close()
        op_conn.close()
        self.assertIsNone(srv.proc.poll(), 'front end must never restart')

        # --- Archive page contains only the replacement reading ----------------
        arch_conn, arch_st = srv.client()
        self.assertEqual(exchange(arch_st, {'archive_open': True}),
                         {'from': 1, 'through': 1})
        self.assertEqual(exchange(arch_st, {'archive_page': [1, 1, 0, 32]}),
                         {'rows': [expected_receipt]})
        state = srv.state()
        self.assertEqual(state['records'],
                         [{'n': 1, 'v': right, 'r': 2, 'c': 1773}])
        self.assertEqual(exchange(arch_st, {'archive_ack': [1, 1]}),
                         {'archived_through': 1})
        arch_conn.close()

        # --- Pause moved onto an ordinary raw; cancel another ticket -----------
        ordinary_raw, ticket_raw = 555, 666
        (control / f'pause_{ordinary_raw}.wait').touch()
        raw_conn, raw_st = srv.client(timeout=30)
        ordinary_box = {}

        def ordinary_read():
            try:
                ordinary_box['reply'] = exchange(raw_st, {'raw': ordinary_raw})
            except Exception as exc:  # noqa: BLE001
                ordinary_box['error'] = repr(exc)

        ordinary_thread = threading.Thread(target=ordinary_read, daemon=True)
        ordinary_thread.start()
        marker_pid = wait_marker(control, ordinary_raw)
        self.assertEqual(marker_pid.split()[0], str(p2),
                         'the ordinary raw is parked on the original batch worker')
        time.sleep(0.1)

        ticket_conn, ticket_st = srv.client(timeout=30)
        self.assertEqual(exchange(ticket_st, {'capture_start': [2, ticket_raw]}),
                         {'started': 2})
        t0 = time.monotonic()
        cancel2 = exchange(ticket_st, {'capture_cancel': 2})
        cancel2_dt = time.monotonic() - t0
        self.assertEqual(cancel2, {'cancelled': 2})
        self.assertLess(cancel2_dt, 1.0)
        self.assertEqual(exchange(ticket_st, {'capture_result': 2}),
                         {'error': 'capture cancelled'})
        ticket_conn.close()

        (control / f'release_{ordinary_raw}').touch()
        ordinary_thread.join(timeout=10)
        self.assertNotIn('error', ordinary_box, ordinary_box)
        self.assertEqual(ordinary_box['reply'],
                         {'revision': 2, 'worker_pid': p2,
                          'corrected': ordinary_raw * 2 - 3})
        raw_conn.close()
        wait_log_line(control, f'{p2} 2 {ordinary_raw} ')
        time.sleep(0.5)  # let the cancelled ticket's private worker wrap up
        self.assertEqual([row['n'] for row in srv.state()['records']], [])

        # --- Cancelling a committed ticket reports finished, receipt survives --
        final_conn, final_st = srv.client(timeout=30)
        self.assertEqual(exchange(final_st, {'capture_start': [2, 42]}),
                         {'started': 3})
        self.assertEqual(poll_ticket(final_st, 3),
                         {'seq': 2, 'raw': 42, 'revision': 2, 'corrected': 81})
        self.assertEqual(exchange(final_st, {'capture_cancel': 3}),
                         {'error': 'capture finished'})
        self.assertEqual(exchange(final_st, {'capture_cancel': 3}),
                         {'error': 'capture finished'})
        self.assertEqual(exchange(final_st, {'capture_result': 3}),
                         {'seq': 2, 'raw': 42, 'revision': 2, 'corrected': 81})
        final_conn.close()

        # The whole scenario never exceeds two live calibration workers.
        self.assertLessEqual(len(pause_worker_pids(srv)), 2)


class TicketBusyGateTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='ticket-gate-', dir='/tmp')
        self.base = Path(self._tmp.name)
        self.servers = []

    def tearDown(self):
        for server in self.servers:
            server.stop()
        self._tmp.cleanup()

    def _server(self, name, worker, env):
        directory = self.base / name
        directory.mkdir(parents=True, exist_ok=True)
        server = StoreServer(directory, worker=worker, env=env)
        server.start()
        self.servers.append(server)
        return server

    def test_start_busy_during_trial_and_ticket_uses_promoted_calibration(self):
        control = self.base / 'trial-ctrl'
        control.mkdir()
        srv = self._server('trial-svc', HERE / 'trial_worker.py',
                           {'TRIAL_CONTROL_DIR': str(control)})
        op_conn, op_st = srv.client(timeout=30)
        box = {}

        def run_trial():
            try:
                box['reply'] = exchange(
                    op_st, {'revision': 2, 'gain': 2, 'bias': -3,
                            'checks': [[15, 27]]})
            except Exception as exc:  # noqa: BLE001
                box['error'] = repr(exc)

        thread = threading.Thread(target=run_trial, daemon=True)
        thread.start()
        time.sleep(0.7)  # candidate parked at the trial worker's go gate
        self.assertEqual(srv.exchange({'capture_start': [1, 100]}),
                         {'error': 'capture busy'})
        self.assertEqual(srv.exchange({'status': True})['revision'], 1)

        (control / 'go').touch()
        thread.join(timeout=8)
        self.assertNotIn('error', box, box)
        self.assertEqual(box['reply']['revision'], 2)

        self.assertEqual(srv.exchange({'capture_start': [1, 100]}),
                         {'started': 1})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 1),
                             {'seq': 1, 'raw': 100, 'revision': 2, 'corrected': 197})
        finally:
            stream.close()
            conn.close()
            op_conn.close()

    def test_start_busy_while_retired_worker_drains_then_uses_new_calibration(self):
        control = self.base / 'drain-ctrl'
        control.mkdir()
        srv = self._server('drain-svc', PAUSE_WORKER,
                           {'TICKET_CONTROL_DIR': str(control)})
        (control / 'pause_15.wait').touch()

        raw_conn, raw_st = srv.client(timeout=30)
        box = {}

        def ordinary_raw():
            try:
                box['reply'] = exchange(raw_st, {'raw': 15})
            except Exception as exc:  # noqa: BLE001
                box['error'] = repr(exc)

        thread = threading.Thread(target=ordinary_raw, daemon=True)
        thread.start()
        wait_marker(control, 15)
        time.sleep(0.1)

        promoted = srv.exchange({'revision': 2, 'gain': 2, 'bias': -3})
        self.assertEqual(promoted.get('revision'), 2, promoted)
        time.sleep(0.2)
        # The rev-1 worker is still draining the parked ordinary raw.
        self.assertEqual(srv.exchange({'capture_start': [1, 100]}),
                         {'error': 'capture busy'})

        (control / 'release_15').touch()
        thread.join(timeout=8)
        self.assertNotIn('error', box, box)
        self.assertEqual(box['reply']['revision'], 1)
        self.assertEqual(box['reply']['corrected'], 15)
        self.assertNotEqual(box['reply']['worker_pid'], promoted['worker_pid'])
        raw_conn.close()

        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and len(pause_worker_pids(srv)) != 1:
            time.sleep(0.02)
        time.sleep(0.3)

        started = srv.exchange({'capture_start': [1, 100]})
        self.assertEqual(started, {'started': 1})
        conn, stream = srv.client()
        try:
            self.assertEqual(poll_ticket(stream, 1),
                             {'seq': 1, 'raw': 100, 'revision': 2, 'corrected': 197})
        finally:
            stream.close()
            conn.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
