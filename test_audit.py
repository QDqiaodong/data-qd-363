"""Acceptance tests for the LQ01 FIFO volume audit on the live front end.

The real ``normalizer.py`` runs as a subprocess and a helper thread emulates
the trusted instrument writing one LQ01 volume into a local FIFO.
"""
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
import unittest
from pathlib import Path

from audit_io import (
    FifoDevice,
    audit_request,
    d_segment,
    g_segment,
    offer_volume,
    serve_fifo,
    trailer,
    volume,
)
from normalizer import (
    AUDIT_MAGIC,
    MAX_COVERAGE,
    MAX_VOLUME_SAMPLES,
    MAX_VOLUME_SLOTS,
    put,
    take,
)

HERE = Path(__file__).resolve().parent
SERVER = HERE / 'normalizer.py'

# Profile 0 accepts every reading exactly (gain 1, bias 0, tolerance 0 is too
# strict, so use a wide tolerance); profile 1 flags only the middle pairs.
PROFILES = [(1, 0, 5), (1, 0, 0)]
# Four readings whose middle two miss the standard channel under profile 1.
PAIRS = [(10, 10), (20, 25), (-20, -25), (-10, -10)]


class AuditServer:
    def __init__(self, base):
        self.base = Path(base)
        self.base.mkdir(parents=True, exist_ok=True)
        self.sock = self.base / 'svc.sock'
        self.fifo = self.base / 'audit.fifo'
        os.mkfifo(self.fifo)
        self.proc = None

    def start(self):
        try:
            self.sock.unlink()
        except FileNotFoundError:
            pass
        cmd = [sys.executable, '-B', str(SERVER), str(self.sock)]
        self.proc = subprocess.Popen(
            cmd, cwd=str(HERE), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f'server exited rc={self.proc.returncode}: '
                    + self.proc.stderr.read().decode(errors='replace')[-2000:])
            readable, _, _ = select.select([self.proc.stdout], [], [], 0.2)
            if readable and self.proc.stdout.readline() == b'ready\n':
                return self
        self.stop()
        raise TimeoutError('audit server did not become ready')

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)

    def connect(self):
        conn = socket.socket(socket.AF_UNIX)
        conn.settimeout(8)
        conn.connect(str(self.sock))
        return conn, conn.makefile('rwb')

    def audit(self, stream, profiles=None, run=2, coverage=1, fifo=None):
        request = audit_request(
            str(fifo or self.fifo), profiles or PROFILES, run, coverage)
        put(stream, request)
        return take(stream)


def split_volume(with_gap, profile_index=1, total=None):
    segments = [PAIRS[:2], PAIRS[2:]]
    gaps = [(0, 1)] if with_gap else []
    if total is None:
        total = 4 + (1 if with_gap else 0)
    return volume(segments, gaps, profile_index, total)


class AuditAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='audit-', dir='/tmp')
        self.server = AuditServer(self.temp.name).start()
        self.addCleanup(self.server.stop)
        self.addCleanup(self.temp.cleanup)

    # ---- acceptance scenario ----------------------------------------------------------

    def test_cross_segment_run_holds_at_first_slot(self):
        _conn, stream = self.server.connect()
        with stream:
            writer = serve_fifo(str(self.server.fifo), [split_volume(False)])
            reply = self.server.audit(stream)
            writer.join(5)
        self.assertEqual(reply, {
            'volume': {'profile': 1, 'pairs': 4, 'missing': 0},
            'decision': 'hold',
            'first_run': 2,
        })

    def test_gap_between_pairs_breaks_run_and_volume_releases(self):
        _conn, stream = self.server.connect()
        with stream:
            writer = serve_fifo(
                str(self.server.fifo), [split_volume(True)])
            reply = self.server.audit(stream)
            writer.join(5)
        self.assertEqual(reply, {
            'volume': {'profile': 1, 'pairs': 4, 'missing': 1},
            'decision': 'release',
            'first_run': None,
        })

    def test_higher_coverage_threshold_forces_repeat(self):
        _conn, stream = self.server.connect()
        with stream:
            writer = serve_fifo(
                str(self.server.fifo), [split_volume(True)])
            reply = self.server.audit(stream, coverage=3)
            writer.join(5)
        self.assertEqual(reply['decision'], 'repeat')
        self.assertIsNone(reply['first_run'])
        self.assertEqual(reply['volume'],
                         {'profile': 1, 'pairs': 4, 'missing': 1})

    def test_truncated_volume_is_incomplete_then_session_recovers(self):
        full = split_volume(False)
        # Drop the final four bytes (the last reading pair is partly written).
        truncated = full[:-4]
        _conn, stream = self.server.connect()
        with stream:
            writer = serve_fifo(str(self.server.fifo), [truncated])
            reply = self.server.audit(stream)
            writer.join(5)
            self.assertEqual(reply, {'error': 'incomplete volume'})
            # The same session immediately accepts the next valid volume.
            writer = serve_fifo(str(self.server.fifo), [split_volume(False)])
            reply = self.server.audit(stream)
            writer.join(5)
            self.assertEqual(reply['decision'], 'hold')
            self.assertEqual(reply['first_run'], 2)

    def test_pause_after_trailer_without_close_does_not_reply(self):
        conn, stream = self.server.connect()
        with conn, stream:
            device = FifoDevice(str(self.server.fifo))
            payload = split_volume(False)
            thread = threading.Thread(
                target=lambda: (device.open(),
                                device.write(payload),
                                device.hold(0.8),
                                device.close()), daemon=True)
            thread.start()
            put(stream, audit_request(
                str(self.server.fifo), PROFILES, 2, 1))
            # No success while the write end stays open.
            stream.flush()
            deadline = time.monotonic() + 0.4
            while time.monotonic() < deadline:
                readable, _, _ = select.select([conn], [], [], 0.05)
                self.assertFalse(readable, 'volume replied before close')
            # Legacy sessions still get ordinary status/raw answers.
            other, other_stream = self.server.connect()
            with other, other_stream:
                put(other_stream, {'status': True})
                status = take(other_stream)
                self.assertIn('revision', status)
                put(other_stream, {'raw': 12})
                reading = take(other_stream)
                self.assertEqual(reading['corrected'], 12)
            thread.join(5)
            reply = take(stream)
            self.assertEqual(reply['decision'], 'hold')

    def test_disconnect_mid_volume_releases_the_audit_slot(self):
        conn, stream = self.server.connect()
        device = FifoDevice(str(self.server.fifo))

        def open_and_seed():
            device.open()
            device.write(AUDIT_MAGIC)  # leave the volume unfinished

        opener = threading.Thread(target=open_and_seed, daemon=True)
        put(stream, audit_request(
            str(self.server.fifo), PROFILES, 2, 1))
        opener.start()
        opener.join(5)
        time.sleep(0.15)
        # A second audit is rejected while the first session holds the slot.
        probe, probe_stream = self.server.connect()
        with probe, probe_stream:
            put(probe_stream, audit_request(
                str(self.server.fifo), PROFILES, 2, 1))
            self.assertEqual(take(probe_stream), {'error': 'audit busy'})
        # The operator disconnects while the device is still paused.
        stream.close()
        conn.close()
        device.close()
        # Repeatedly offer a complete volume on fresh FIFOs. While the slot is
        # busy the server rejects without opening the FIFO (the offer simply
        # expires); once the disconnect frees it, the volume is ingested.
        request_payload = split_volume(False)
        deadline = time.monotonic() + 3
        verdict = None
        while time.monotonic() < deadline:
            next_fifo = self.server.base / f'next-{time.monotonic_ns()}.fifo'
            os.mkfifo(next_fifo)
            offer = threading.Thread(
                target=offer_volume, args=(str(next_fifo), request_payload),
                daemon=True)
            offer.start()
            ok, ok_stream = self.server.connect()
            ok.settimeout(2)
            with ok, ok_stream:
                put(ok_stream, audit_request(
                    str(next_fifo), PROFILES, 2, 1))
                verdict = take(ok_stream)
            offer.join(3)
            if verdict == {'error': 'audit busy'}:
                time.sleep(0.05)
                continue
            break
        self.assertEqual(verdict['decision'], 'hold')
        self.assertEqual(verdict['first_run'], 2)

    def test_other_sessions_answer_within_400ms_during_slow_device(self):
        _conn, stream = self.server.connect()
        with stream:
            device = FifoDevice(str(self.server.fifo))

            def open_and_seed():
                device.open()
                # Volume deliberately left unfinished to hold the audit.
                device.write(AUDIT_MAGIC)

            opener = threading.Thread(target=open_and_seed, daemon=True)
            put(stream, audit_request(
                str(self.server.fifo), PROFILES, 2, 1))
            opener.start()
            opener.join(5)
            self.addCleanup(device.close)
            other, other_stream = self.server.connect()
            with other, other_stream:
                for request, key in (
                        ({'status': True}, 'revision'),
                        ({'raw': 7}, 'corrected')):
                    start = time.monotonic()
                    put(other_stream, request)
                    reply = take(other_stream)
                    elapsed = time.monotonic() - start
                    self.assertLess(elapsed, 0.4)
                    self.assertIn(key, reply)

    # ---- busy / invalid request matrix ------------------------------------------------

    def test_busy_volume_rejects_second_valid_audit(self):
        _conn, first = self.server.connect()
        with first:
            device = FifoDevice(str(self.server.fifo))
            # The front end opens its read end only after receiving the
            # request, so the writer must connect concurrently.
            def open_and_write():
                device.open()
                device.write(AUDIT_MAGIC)

            opener = threading.Thread(target=open_and_write, daemon=True)
            put(first, audit_request(
                str(self.server.fifo), PROFILES, 2, 1))
            opener.start()
            opener.join(5)
            self.addCleanup(device.close)
            time.sleep(0.15)  # let the first session enter the volume
            _other, second = self.server.connect()
            with second:
                put(second, audit_request(
                    str(self.server.fifo), PROFILES, 2, 1))
                self.assertEqual(take(second), {'error': 'audit busy'})
                # Malformed requests are still rejected as invalid, never busy.
                put(second, {
                    'audit_fifo': str(self.server.fifo),
                    'profiles': [], 'run': 2, 'coverage': 1})
                self.assertEqual(
                    take(second), {'error': 'invalid audit request'})
                put(second, audit_request(
                    str(self.server.base / 'missing.fifo'), PROFILES, 2, 1))
                self.assertEqual(
                    take(second), {'error': 'invalid audit request'})
                # Legacy traffic stays alive while a volume is in progress.
                put(second, {'status': True})
                self.assertIn('revision', take(second))

    def test_invalid_audit_requests(self):
        _conn, stream = self.server.connect()
        with stream:
            good_profiles = PROFILES
            base = audit_request(str(self.server.fifo), good_profiles, 2, 1)
            bad_cases = [
                {'audit_fifo': 12, 'profiles': good_profiles,
                 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo), 'profiles': [],
                 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': good_profiles + [(1, 0, 0)] * 7,
                 'run': 2, 'coverage': 1},  # 9 profiles
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(0, 0, 0)], 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(33, 0, 0)], 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 10001, 0)], 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0, -1)], 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0, 64020001)], 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0, 0)], 'run': 1, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0, 0)], 'run': 33, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0, 0)], 'run': 2, 'coverage': 0},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0, 0)], 'run': 2, 'coverage': MAX_COVERAGE + 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': (1, 0, 0), 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': [(1, 0)], 'run': 2, 'coverage': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': good_profiles, 'run': 2},  # missing field
                {'audit_fifo': str(self.server.fifo),
                 'profiles': good_profiles, 'run': 2,
                 'coverage': 1, 'extra': 1},
                {'audit_fifo': str(self.server.fifo),
                 'profiles': good_profiles, 'run': True, 'coverage': 1},
            ]
            for case in bad_cases:
                put(stream, case)
                self.assertEqual(
                    take(stream), {'error': 'invalid audit request'},
                    f'case accepted: {case}')
            # A regular file is not a FIFO.
            regular = self.server.base / 'not-a-fifo'
            regular.write_text('x')
            put(stream, audit_request(
                str(regular), good_profiles, 2, 1))
            self.assertEqual(take(stream),
                             {'error': 'invalid audit request'})
            # A missing path is an invalid request too.
            put(stream, audit_request(
                str(self.server.base / 'missing.fifo'), good_profiles, 2, 1))
            self.assertEqual(take(stream),
                             {'error': 'invalid audit request'})
            # The rejected requests never armed the busy flag.
            writer = serve_fifo(
                str(self.server.fifo), [split_volume(False)])
            put(stream, base)
            self.assertEqual(take(stream)['decision'], 'hold')
            writer.join(5)

    # ---- invalid volumes --------------------------------------------------------------

    def test_invalid_volume_matrix(self):
        _conn, stream = self.server.connect()
        with stream:
            def run_case(payload, expected='invalid volume'):
                writer = serve_fifo(str(self.server.fifo), [payload])
                put(stream, audit_request(
                    str(self.server.fifo), PROFILES, 2, 1))
                self.assertEqual(take(stream), {'error': expected})
                writer.join(5)

            good = split_volume(False)
            run_case(b'XQ01' + good[4:])  # bad magic
            # Zero-count data segment.
            run_case(b'LQ01' + b'D' + struct.pack('<H', 0)
                     + trailer(1, 0))
            # G with a zero slot count.
            run_case(b'LQ01' + d_segment(PAIRS[:1])
                     + g_segment(0) + trailer(1, 1))
            # Raw reading out of range.
            bad_pairs = d_segment([(1_000_001, 0)])
            run_case(b'LQ01' + bad_pairs + trailer(1, 1))
            # Standard reading out of range.
            bad_pairs = d_segment([(1, 32_010_001)])
            run_case(b'LQ01' + bad_pairs + trailer(1, 1))
            # Trailer profile index out of range.
            run_case(b'LQ01' + d_segment(PAIRS[:1]) + trailer(2, 1))
            # Trailer total mismatches the received slots.
            run_case(b'LQ01' + d_segment(PAIRS[:1]) + trailer(1, 2))
            # Trailing byte after the trailer and close.
            run_case(good + b'\x00')
            # No reading pair before the trailer.
            run_case(b'LQ01' + trailer(1, 0))
            # Total slots above the volume ceiling via a huge gap.
            run_case(b'LQ01' + d_segment(PAIRS[:1])
                     + g_segment(MAX_VOLUME_SLOTS) + trailer(
                         1, MAX_VOLUME_SLOTS + 1))

    def test_audit_does_not_change_active_calibration(self):
        _conn, stream = self.server.connect()
        with stream:
            put(stream, {'status': True})
            before = take(stream)
            writer = serve_fifo(
                str(self.server.fifo), [split_volume(False)])
            self.server.audit(stream)
            writer.join(5)
            put(stream, {'status': True})
            after = take(stream)
            self.assertEqual(before, after)
            put(stream, {'raw': 12})
            self.assertEqual(take(stream)['corrected'], 12)

    # ---- memory ceiling at the maximum volume -----------------------------------------

    def test_full_slot_volume_memory_increment(self):
        # RSS is measured on the front end process around one maximum volume:
        # 4096 pairs in one data segment plus gap slots filling to the ceiling.
        gap = MAX_VOLUME_SLOTS - MAX_VOLUME_SAMPLES
        payload = (
            AUDIT_MAGIC
            + d_segment([(i % 2 and -1 or 1, 0)
                         for i in range(MAX_VOLUME_SAMPLES)])
            + g_segment(gap)
            + trailer(0, MAX_VOLUME_SLOTS)
        )

        def rss_kb():
            text = Path(f'/proc/{self.server.proc.pid}/status').read_text()
            for line in text.splitlines():
                if line.startswith('VmRSS:'):
                    return int(line.split()[1])
            raise RuntimeError('VmRSS unavailable')

        _conn, stream = self.server.connect()
        with stream:
            # Warm allocators with one ordinary request first, then let RSS
            # settle before the measurement window opens.
            put(stream, {'status': True})
            take(stream)
            time.sleep(0.2)
            before = rss_kb()
            writer = serve_fifo(str(self.server.fifo), [payload])
            put(stream, audit_request(
                str(self.server.fifo), PROFILES, 2, MAX_COVERAGE))
            reply = take(stream)
            writer.join(10)
            after = rss_kb()
        self.assertEqual(reply['volume'],
                         {'profile': 0, 'pairs': MAX_VOLUME_SAMPLES,
                          'missing': gap})
        # Profile 0 tolerates every standard reading, so no hold; with
        # 2048 readings of each sign and coverage 524288 the verdict is repeat.
        self.assertEqual(reply['decision'], 'repeat')
        increment_kib = after - before
        self.assertLessEqual(
            increment_kib, 12 * 1024,
            f'RSS grew {increment_kib} KiB (limit 12 MiB)')

    def test_bytes_arriving_at_every_boundary_are_parsed(self):
        # One byte per write exercises arbitrary read boundaries.
        payload = split_volume(False)
        _conn, stream = self.server.connect()
        with stream:
            writer = serve_fifo(
                str(self.server.fifo), [bytes([byte]) for byte in payload],
                delay=0.0005)
            reply = self.server.audit(stream)
            writer.join(15)
        self.assertEqual(reply['decision'], 'hold')
        self.assertEqual(reply['first_run'], 2)


if __name__ == '__main__':
    unittest.main(verbosity=2)
