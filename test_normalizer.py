import unittest

from normalizer import put, take
from scenario import client, exchange, service, wait_file


class NormalizerTests(unittest.TestCase):
    def test_old_work_finishes_and_session_remains_across_worker_replacement(self):
        with service() as folder, client(folder) as original, client(folder) as operator:
            before = exchange(original, {'status': True})
            put(original, {'raw': 15})
            wait_file(folder / 'reading')
            activated = exchange(operator, {'revision': 2, 'gain': 2, 'bias': -3})
            self.assertNotEqual(before['worker_pid'], activated['worker_pid'])
            newest = exchange(operator, {'raw': 15})
            self.assertEqual(newest, {**activated, 'corrected': 27})
            queued = exchange(operator, {'revision': 3, 'gain': 1, 'bias': 1})
            self.assertEqual(queued, {'error': 'previous worker is still draining'})
            (folder / 'release').touch()
            self.assertEqual(take(original), {**before, 'corrected': 15})
            self.assertEqual(exchange(original, {'raw': 15}), newest)

    def test_candidate_refusal_keeps_existing_worker(self):
        with service() as folder, client(folder) as conn:
            before = exchange(conn, {'raw': 14})
            rejected = exchange(conn, {'revision': 2, 'gain': 0, 'bias': 1})
            self.assertEqual(rejected, {'error': 'candidate rejected its calibration'})
            self.assertEqual(exchange(conn, {'raw': 14}), before)
            stale = exchange(conn, {'revision': 1, 'gain': 2, 'bias': 1})
            self.assertEqual(stale, {'error': 'calibration revision is stale'})

    def test_bad_measurement_does_not_close_session(self):
        with service() as folder, client(folder) as conn:
            self.assertEqual(exchange(conn, {'raw': True}), {'error': 'raw measurement outside supported range'})
            self.assertEqual(exchange(conn, {'raw': -11})['corrected'], -11)
