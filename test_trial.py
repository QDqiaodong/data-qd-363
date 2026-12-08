import socket
import threading
import time
import unittest
from pathlib import Path

from normalizer import MAX_CHECKS, MAX_EXPECTED, put, take, valid_checks
from scenario import client, exchange, service

HERE = Path(__file__).resolve().parent

REV2 = {'revision': 2, 'gain': 2, 'bias': -3}
REV2_CHECKS = {'checks': [[15, 27], [10, 17]]}
REV3 = {'revision': 3, 'gain': 1, 'bias': 1}

RAW_OK = {'raw': 15}
RAW_BAD = {'raw': True}


def touch(folder, name):
    (folder / name).touch()


def remove(folder, name):
    path = folder / name
    if path.exists():
        path.unlink()


def connect(folder):
    conn = socket.socket(socket.AF_UNIX)
    conn.settimeout(5)
    conn.connect(str(folder / 'service.sock'))
    return conn, conn.makefile('rwb')


def send_async(stream, message):
    thread = threading.Thread(target=put, args=(stream, message), daemon=True)
    thread.start()
    return thread


def trial_service():
    return service(worker=HERE / 'trial_worker.py', control_dir=True)


def reserve(folder, n, revision):
    conn, stream = connect(folder)
    reply = exchange(stream, {'reserve': n, 'revision': revision})
    return conn, stream, reply


def drain(conn, stream):
    try:
        stream.close()
    finally:
        conn.close()


def read_computed(folder):
    path = folder / 'computed.log'
    if not path.exists():
        return []
    return [line.split() for line in path.read_text().splitlines() if line]


class CheckValidationTests(unittest.TestCase):
    def test_check_array_validation(self):
        self.assertIsNotNone(valid_checks([[1, 2]]))
        self.assertIsNone(valid_checks([]))
        self.assertIsNone(valid_checks([[1, 2]] * (MAX_CHECKS + 1)))
        self.assertIsNone(valid_checks([1]))
        self.assertIsNone(valid_checks([[1]]))
        self.assertIsNone(valid_checks([[1, 2, 3]]))
        self.assertIsNone(valid_checks([[True, 2]]))
        self.assertIsNone(valid_checks([[1, 1.0]]))
        self.assertIsNone(valid_checks([[1_000_001, 0]]))
        self.assertIsNone(valid_checks([[0, MAX_EXPECTED + 1]]))
        self.assertIsNone(valid_checks([[0, -(MAX_EXPECTED + 1)]]))


class TrialProtocolTests(unittest.TestCase):
    def test_invalid_checks_are_rejected_anytime(self):
        with service() as folder, client(folder) as conn:
            for bad in (
                [],
                [[1]],
                [['x', 1]],
                [[1, 2], [3]],
                [[0, MAX_EXPECTED + 1]],
            ):
                self.assertEqual(exchange(conn, {**REV2, 'checks': bad}), {'error': 'invalid checks'})
            self.assertEqual(exchange(conn, {'status': True})['revision'], 1)

    def test_reserve_requires_a_matching_trial_and_valid_shape(self):
        with service() as folder, client(folder) as conn:
            self.assertEqual(exchange(conn, {'reserve': 1, 'revision': 2}), {'error': 'no trial'})
            for bad in (
                {'reserve': 0, 'revision': 2},
                {'reserve': 17, 'revision': 2},
                {'reserve': '1', 'revision': 2},
                {'reserve': 1, 'revision': 0},
                {'reserve': 1},
            ):
                self.assertEqual(exchange(conn, bad), {'error': 'invalid reserve'})

    def test_trial_timeout_fails_and_revision_can_be_retried(self):
        with trial_service() as folder, client(folder) as conn:
            start = time.monotonic()
            reply = exchange(conn, {**REV2, **REV2_CHECKS})
            elapsed = time.monotonic() - start
            self.assertEqual(reply, {'error': 'candidate checks failed'})
            self.assertGreaterEqual(elapsed, 3.0)
            self.assertLess(elapsed, 4.5)
            self.assertEqual(exchange(conn, {'status': True})['revision'], 1)
            touch(folder, 'go')
            self.assertEqual(exchange(conn, {**REV2, **REV2_CHECKS})['revision'], 2)

    def test_truncated_and_malformed_replies_fail_the_trial(self):
        with trial_service() as folder, client(folder) as conn:
            touch(folder, 'go')
            touch(folder, 'truncated2')
            self.assertEqual(exchange(conn, {**REV2, **REV2_CHECKS}), {'error': 'candidate checks failed'})
            self.assertEqual(exchange(conn, {'status': True})['revision'], 1)
            remove(folder, 'truncated2')
            self.assertEqual(exchange(conn, {**REV2, **REV2_CHECKS})['revision'], 2)

        with trial_service() as folder, client(folder) as conn:
            touch(folder, 'go')
            touch(folder, 'bad2')
            self.assertEqual(exchange(conn, {**REV2, **REV2_CHECKS}), {'error': 'candidate checks failed'})
            remove(folder, 'bad2')
            self.assertEqual(exchange(conn, {**REV2, **REV2_CHECKS})['revision'], 2)

    def test_candidate_exiting_on_first_calculation_is_rejected(self):
        with trial_service() as folder, client(folder) as conn:
            holder = send_async(conn, {**REV2, 'checks': [[15, 27]]})
            time.sleep(0.3)
            # The candidate becomes ready, then exits instead of answering even
            # its first reference reading; the active revision-1 worker survives.
            touch(folder, 'exit1')
            touch(folder, 'go')
            holder.join(timeout=5)
            self.assertEqual(take(conn), {'error': 'candidate checks failed'})
            self.assertEqual(exchange(conn, {'status': True})['revision'], 1)
            # Same revision number can be retried successfully.
            remove(folder, 'exit1')
            self.assertEqual(exchange(conn, {**REV2, **REV2_CHECKS})['revision'], 2)

    def test_status_returns_within_budget_while_candidate_never_readies(self):
        with trial_service() as folder, client(folder) as slow, client(folder) as probe:
            send_async(slow, {**REV2, **REV2_CHECKS})
            time.sleep(0.3)
            for _ in range(3):
                start = time.monotonic()
                reply = exchange(probe, {'status': True})
                self.assertLess(time.monotonic() - start, 0.4)
                self.assertEqual(reply['revision'], 1)

    def test_one_trial_at_a_time_and_status_stays_responsive(self):
        with trial_service() as folder, client(folder) as operator, client(folder) as other:
            holder = send_async(operator, {**REV2, **REV2_CHECKS})
            time.sleep(0.3)
            start = time.monotonic()
            self.assertEqual(exchange(other, {**REV3, 'checks': [[1, 2]]}), {'error': 'trial in progress'})
            self.assertLess(time.monotonic() - start, 0.4)
            start = time.monotonic()
            self.assertEqual(exchange(other, {'status': True})['revision'], 1)
            self.assertLess(time.monotonic() - start, 0.4)
            self.assertEqual(exchange(other, RAW_OK)['revision'], 1)
            touch(folder, 'go')
            holder.join(timeout=5)
            self.assertEqual(take(operator)['revision'], 2)

    def test_illegal_in_batch_reading_consumes_a_row(self):
        with trial_service() as folder, client(folder) as operator:
            holder = send_async(operator, {**REV2, **REV2_CHECKS})
            time.sleep(0.3)
            conn, stream, reply = reserve(folder, 2, 2)
            self.assertEqual(reply, {'reserved': 2, 'revision': 2})
            # Rejected immediately without a worker call and without waiting for the trial.
            self.assertEqual(exchange(stream, RAW_BAD),
                             {'error': 'raw measurement outside supported range'})
            touch(folder, 'go')
            holder.join(timeout=5)
            self.assertEqual(take(operator)['revision'], 2)
            # One row remains; the batch then completes against the candidate worker.
            self.assertEqual(exchange(stream, RAW_OK)['revision'], 2)
            drain(conn, stream)
            self.assertEqual([row for row in read_computed(folder) if row[1] == 'True'], [])


class ReservationScenarioTests(unittest.TestCase):
    def test_full_acquisition_scenario(self):
        with trial_service() as folder, client(folder) as operator:
            # Existing session checks status and takes an ordinary revision-1 reading.
            status_conn, status_stream = connect(folder)
            self.assertEqual(exchange(status_stream, {'status': True})['revision'], 1)
            baseline = exchange(status_stream, RAW_OK)
            self.assertEqual(baseline['revision'], 1)
            baseline_pid = baseline['worker_pid']
            service_pid = (folder / 'service.pid').read_text().strip()
            self.assertTrue(service_pid.isdigit())

            # Pause the revision-2 warmup: the candidate worker waits for "go".
            holder = send_async(operator, {**REV2, **REV2_CHECKS})
            time.sleep(0.3)
            computed_at_trial = len(read_computed(folder))

            # Six filler batches leave room for the two acquisition batches,
            # while still proving the eight-batch ceiling below.
            fillers = []
            for _ in range(6):
                conn, stream, reply = reserve(folder, 1, 2)
                self.assertEqual(reply, {'reserved': 1, 'revision': 2})
                fillers.append((conn, stream))
            conn_a, stream_a, reply_a = reserve(folder, 2, 2)
            conn_b, stream_b, reply_b = reserve(folder, 2, 2)
            self.assertEqual(reply_a, {'reserved': 2, 'revision': 2})
            self.assertEqual(reply_b, {'reserved': 2, 'revision': 2})
            # Eight batches are now outstanding; a ninth is refused.
            fconn, fstream, freply = reserve(folder, 1, 2)
            self.assertEqual(freply, {'error': 'reservations full'})
            drain(fconn, fstream)

            # Complete first row from each acquisition connection and send a
            # prefix of the second row without a newline.
            put(stream_a, RAW_OK)
            put(stream_b, RAW_OK)
            conn_a.sendall(b'{"raw": 10')
            conn_b.sendall(b'{"raw": 10')
            time.sleep(0.2)

            # One side shuts its write direction while the trial is undecided.
            conn_b.shutdown(socket.SHUT_WR)

            # The cancelled batch frees a reservation slot within 400ms.
            start = time.monotonic()
            freed = False
            while time.monotonic() - start < 1.0:
                pconn, pstream, preply = reserve(folder, 1, 2)
                if preply == {'reserved': 1, 'revision': 2}:
                    freed = True
                    break
                drain(pconn, pstream)
                time.sleep(0.02)
            self.assertTrue(freed)
            self.assertLess(time.monotonic() - start, 0.4)
            # Read the reservation reply before closing so the service's write
            # of that reply cannot hit a reset peer.
            self.assertEqual(preply, {'reserved': 1, 'revision': 2})
            pconn.shutdown(socket.SHUT_WR)
            drain(pconn, pstream)

            # No new worker calculation happened while the trial was undecided
            # (the only logged computation is the pre-trial baseline reading).
            self.assertEqual(len(read_computed(folder)), computed_at_trial)

            # Candidate passes the first check and exits before answering the second.
            touch(folder, 'exit2')
            touch(folder, 'go')
            holder.join(timeout=5)
            self.assertEqual(take(operator), {'error': 'candidate checks failed'})

            # The live connection finishes its first row on the revision-1 worker.
            a_first = take(stream_a)
            self.assertEqual(a_first['revision'], 1)
            self.assertEqual(a_first['worker_pid'], baseline_pid)
            # The half-closed connection is released and never computed anything;
            # it either receives a cancellation notice or an end of stream.
            try:
                b_notice = take(stream_b)
                self.assertEqual(b_notice, {'error': 'batch cancelled'})
                self.assertRaises(EOFError, take, stream_b)
            except EOFError:
                pass
            drain(conn_b, stream_b)
            computed = read_computed(folder)
            # The only revision-2 computations are the candidate's own trial
            # checks (raw 15 and 10); no reserved acquisition batch ever ran on
            # the failed candidate, and the half-sent second row was not read.
            rev2_rows = [row for row in computed if row[0] == '2']
            self.assertTrue(all(row[1] in ('15', '10') for row in rev2_rows))
            self.assertNotIn(['1', '10'], computed)

            # Retry the same revision number; this trial passes. Hold the new
            # candidate at "ready" by removing the go file until D is registered.
            remove(folder, 'exit2')
            remove(folder, 'go')
            holder = send_async(operator, {**REV2, **REV2_CHECKS})
            time.sleep(0.3)

            # Another batch is registered during the retry.
            conn_d, stream_d, reply_d = reserve(folder, 2, 2)
            self.assertEqual(reply_d, {'reserved': 2, 'revision': 2})

            touch(folder, 'go')
            holder.join(timeout=5)
            promoted = take(operator)
            self.assertEqual(promoted['revision'], 2)
            self.assertNotEqual(promoted['worker_pid'], baseline_pid)

            # A completes its buffered second row, still pinned to the old worker.
            conn_a.sendall(b'}\n')
            a_second = take(stream_a)
            self.assertEqual(a_second['revision'], 1)
            self.assertEqual(a_second['worker_pid'], baseline_pid)
            drain(conn_a, stream_a)

            # D's first row uses the freshly promoted revision 2.
            put(stream_d, RAW_OK)
            d_first = take(stream_d)
            self.assertEqual(d_first['revision'], 2)

            # While the retired revision-1 worker is still draining the filler
            # batches, another hot update is refused with the legacy behavior.
            blocked = exchange(operator, REV3)
            self.assertEqual(blocked, {'error': 'previous worker is still draining'})

            # Drain the six filler batches; once their references go, the
            # revision-1 worker retires and revision 3 can be published.
            for fconn, fstream in fillers:
                self.assertEqual(exchange(fstream, RAW_OK)['revision'], 1)
                drain(fconn, fstream)

            # Revision 3 is published before D's final row; D stays on revision 2.
            self.assertEqual(exchange(operator, REV3)['revision'], 3)
            put(stream_d, RAW_OK)
            d_second = take(stream_d)
            self.assertEqual(d_second['revision'], 2)
            # Batch complete: ordinary requests on this same connection now see rev 3.
            self.assertEqual(exchange(stream_d, RAW_OK)['revision'], 3)
            drain(conn_d, stream_d)

            # Both surviving acquisition connections now read revision 3.
            self.assertEqual(exchange(status_stream, RAW_OK)['revision'], 3)
            drain(status_conn, status_stream)
            with client(folder) as fresh:
                self.assertEqual(exchange(fresh, RAW_OK)['revision'], 3)

            # The service process identity never changed.
            self.assertEqual((folder / 'service.pid').read_text().strip(), service_pid)


if __name__ == '__main__':
    unittest.main(verbosity=2)
