"""Unix-socket front end for rolling replacement of acquisition workers."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import select
import socket
import socketserver
import stat as stat_module
import struct
import subprocess
import sys
import signal
import threading
from threading import Event, Lock
import time

LIMIT = 8192
TIMEOUT = 6
TRIAL_TIMEOUT = 3.0
TRIAL_POLL = 0.05
RESERVE_LIMIT = 8
MAX_RESERVE_ROWS = 16
MAX_CHECKS = 8
MAX_EXPECTED = 32_010_000
MAX_REVISION = (1 << 31) - 1

# Durable capture/archive handoff (--store DIR).
RAW_RANGE = 1_000_000
MAX_SEQ = (1 << 31) - 1
STORE_CAPACITY = 512
MAX_ARCHIVE_PAGE = 32
STORE_STATE_FILE = 'store.json'
STORE_TMP_FILE = 'store.json.tmp'
STORE_KEYS = ('capture', 'capture_start', 'capture_result', 'capture_cancel',
              'archive_open', 'archive_page', 'archive_ack')
TICKET_START_KEY = 'capture_start'
TICKET_RESULT_KEY = 'capture_result'
TICKET_CANCEL_KEY = 'capture_cancel'
CRASH_SPEC_RE = re.compile(r'^(?P<kind>capture|ack):(?P<num>\d+):(?P<phase>before|after)$')

# Removable-medium vault (--vault A B C): erasure-coded frozen-window archive.
# Every record is packed as raw i32 + revision i32 + corrected i64 (sequence
# numbers are implicit in record order), the window image is split into two
# halves, and the three media hold half-1, half-2 and their XOR, so any two
# media rebuild the whole window.  One file per medium, rewritten in place:
# at every request boundary (and after any SIGKILL) a medium holds at most one
# image, well under the 6 KiB logical budget, temp files included.
VAULT_FILE = 'vault.dat'
VAULT_MAGIC = b'VLT1'
VAULT_RECORD_SIZE = 16
VAULT_MEDIA = 3
VAULT_MEDIUM_LIMIT = 6 * 1024
INT32_MIN = -(1 << 31)
INT32_MAX = (1 << 31) - 1
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1

# Trusted-instrument volume audit over a local FIFO (audit_fifo request).
AUDIT_MAGIC = b'LQ01'
MAX_PROFILES = 8
MAX_GAIN = 32
MAX_BIAS = 10_000
MAX_TOLERANCE = 64_020_000
MIN_RUN = 2
MAX_RUN = 32
MIN_COVERAGE = 1
MAX_COVERAGE = 524_288
MAX_VOLUME_SAMPLES = 4096
MAX_VOLUME_SLOTS = 1_048_576
MAX_STANDARD_READING = 32_010_000
AUDIT_FIFO_CHUNK = 65_536
# Kept well under the 400 ms budget so peer disconnects are noticed promptly.
AUDIT_POLL_MS = 100


class Rejected(ValueError):
    pass


class TrialFailed(Exception):
    pass


class IncompleteVolume(Exception):
    """The writer closed before every declared volume byte arrived."""


class InvalidVolume(Exception):
    """A complete stream violated the LQ01 volume contract."""


def put(stream, data):
    stream.write(json.dumps(data, separators=(',', ':')).encode() + b'\n')
    stream.flush()


def take(stream):
    raw = stream.readline(LIMIT + 1)
    if not raw:
        raise EOFError
    if len(raw) > LIMIT or not raw.endswith(b'\n'):
        raise Rejected('invalid message framing')
    return _decode(raw)


def take_with_deadline(sock, deadline, prebuffer=b''):
    """Read one newline-framed JSON object directly from the socket.

    The socket timeout is reset on every chunk so an idle connection yields
    socket.timeout without poisoning a BufferedReader; callers can then poll
    reservation state and peer shutdown before trying again. On timeout the
    bytes accumulated so far are returned alongside the exception so partial
    lines are never lost. Any bytes past the first newline are returned for
    the caller to retain as a prebuffer.
    """
    chunks = []
    if prebuffer:
        chunks.append(prebuffer)
    while True:
        remaining = deadline - time.monotonic()
        sock.settimeout(max(0.001, remaining))
        try:
            chunk = sock.recv(min(65536, LIMIT + 1))
        except socket.timeout:
            # Report bytes gathered so far as a soft timeout; the caller polls
            # reservation state and peer shutdown, then calls back with them.
            raise socket.timeout(b''.join(chunks))
        if not chunk:
            if chunks:
                raise Rejected('invalid message framing')
            raise EOFError
        chunks.append(chunk)
        total = sum(len(part) for part in chunks)
        if total > LIMIT:
            raise Rejected('invalid message framing')
        data = b''.join(chunks)
        newline = data.find(b'\n')
        if newline != -1:
            line = data[:newline]
            leftover = data[newline + 1:]
            if b'\n' in leftover:
                raise Rejected('invalid message framing')
            return _decode(line), leftover
        if time.monotonic() >= deadline:
            raise socket.timeout(b''.join(chunks))


def _decode(raw):
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise Rejected('invalid message JSON') from exc
    if type(value) is not dict:
        raise Rejected('expected an object')
    return value


def valid_checks(value):
    """Return the normalized check list, or None when the array is invalid."""
    if type(value) is not list or not 1 <= len(value) <= MAX_CHECKS:
        return None
    checks = []
    for pair in value:
        if type(pair) is not list or len(pair) != 2:
            return None
        raw, expected = pair
        if type(raw) is not int or not -1_000_000 <= raw <= 1_000_000:
            return None
        if type(expected) is not int or abs(expected) > MAX_EXPECTED:
            return None
        checks.append((raw, expected))
    return checks


def valid_audit_request(message):
    """Validate an ``audit_fifo`` request and return its fields, or None."""
    if type(message) is not dict or set(message) != {
            'audit_fifo', 'profiles', 'run', 'coverage'}:
        return None
    fifo, profiles, run, coverage = (
        message['audit_fifo'], message['profiles'],
        message['run'], message['coverage'])
    if type(fifo) is not str or not fifo:
        return None
    if type(run) is not int or not MIN_RUN <= run <= MAX_RUN:
        return None
    if type(coverage) is not int or not MIN_COVERAGE <= coverage <= MAX_COVERAGE:
        return None
    if type(profiles) is not list or not 1 <= len(profiles) <= MAX_PROFILES:
        return None
    normalized = []
    for profile in profiles:
        if type(profile) is not list or len(profile) != 3:
            return None
        gain, bias, tolerance = profile
        if type(gain) is not int or not 1 <= gain <= MAX_GAIN:
            return None
        if type(bias) is not int or not -MAX_BIAS <= bias <= MAX_BIAS:
            return None
        if type(tolerance) is not int or not 0 <= tolerance <= MAX_TOLERANCE:
            return None
        normalized.append((gain, bias, tolerance))
    return fifo, normalized, run, coverage


def readable_fifo(path):
    try:
        info = os.stat(path)
    except OSError:
        return False
    return stat_module.S_ISFIFO(info.st_mode) and os.access(path, os.R_OK)


class VolumeReader:
    """Streaming parser for one LQ01 binary volume read from a local FIFO.

    The volume is evaluated as its bytes arrive so a maximum-size volume is
    handled with constant extra memory: only the per-profile run state is
    retained, never the sample pairs themselves. Read boundaries may fall on
    any byte.
    """

    def __init__(self, fd, profiles, run, coverage, session=None):
        self.fd = fd
        self.profiles = profiles
        self.run = run
        self.coverage = coverage
        self.session = session
        self.buffer = bytearray()
        self.offset = 0
        self.eof = False
        # On Linux poll cannot tell a writer-less FIFO from an idle connected
        # writer apart (both time out cleanly); a HUP only appears once a
        # writer has connected and gone. Before the first byte every HUP is
        # therefore an open-then-close with no data, while later HUPs end the
        # volume normally.
        self.awaiting_writer = True
        self.pairs = 0
        self.missing = 0
        self.slots = 0
        self.negative = 0
        self.nonnegative = 0
        # Per-profile run tracking, indexed exactly like the request profiles:
        # (current consecutive out-of-tolerance length, first K-run start
        # slot, whether such a run has ever occurred in this volume).
        self.streaks = [[0, None, False] for _ in profiles]

    # ---- byte-oriented FIFO input -----------------------------------------------------

    def _fill(self, minimum):
        """Top the buffer up until ``minimum`` bytes are available or EOF."""
        while self.offset + minimum > len(self.buffer):
            if self.eof:
                raise IncompleteVolume
            poller = select.poll()
            poller.register(self.fd, select.POLLIN)
            ready = dict(poller.poll(AUDIT_POLL_MS))
            if self.session is not None and self.session._peer_closed_raw():
                # The operator connection went away mid-volume; release the
                # audit slot instead of waiting for the device to finish.
                raise EOFError('audit session closed')
            flags = ready.get(self.fd, 0)
            if flags & select.POLLIN:
                try:
                    chunk = os.read(self.fd, AUDIT_FIFO_CHUNK)
                except BlockingIOError:
                    chunk = b''
                except OSError as exc:
                    raise InvalidVolume(str(exc))
                if chunk:
                    self.awaiting_writer = False
                    self.buffer.extend(chunk)
                    # The parser only ever looks near the head; drop consumed
                    # bytes so even a malformed oversized stream cannot grow
                    # the buffer without bound while the writer stays open.
                    if self.offset >= AUDIT_FIFO_CHUNK:
                        del self.buffer[:self.offset]
                        self.offset = 0
                    continue
            if not flags:
                # Clean timeout: either no writer yet, or a connected writer
                # that is paused. Both mean "keep waiting" for the volume.
                continue
            if flags & (select.POLLHUP | select.POLLERR):
                if self.awaiting_writer:
                    # A writer opened and closed without sending any byte.
                    self.eof = True
                    continue
                # Drain any final bytes the kernel still holds, then latch EOF.
                try:
                    tail = os.read(self.fd, AUDIT_FIFO_CHUNK)
                except BlockingIOError:
                    tail = b''
                except OSError as exc:
                    raise InvalidVolume(str(exc))
                if tail:
                    self.buffer.extend(tail)
                    if self.offset >= AUDIT_FIFO_CHUNK:
                        del self.buffer[:self.offset]
                        self.offset = 0
                    continue
                self.eof = True

    def _take(self, size):
        self._fill(size)
        start = self.offset
        self.offset += size
        return bytes(self.buffer[start:self.offset])

    def _u8(self):
        return self._take(1)[0]

    def _u16(self):
        return struct.unpack('<H', self._take(2))[0]

    def _i32(self):
        return struct.unpack('<i', self._take(4))[0]

    def _u32(self):
        return struct.unpack('<I', self._take(4))[0]

    # ---- volume grammar ---------------------------------------------------------------

    def parse(self):
        if self._take(4) != AUDIT_MAGIC:
            raise InvalidVolume('bad volume magic')
        while True:
            tag = self._u8()
            if tag == ord('D'):
                self._data_segment()
            elif tag == ord('G'):
                self._gap_segment()
            elif tag == ord('E'):
                return self._trailer()
            else:
                raise InvalidVolume('unknown segment tag')

    def _data_segment(self):
        count = self._u16()
        if not 1 <= count <= MAX_VOLUME_SAMPLES:
            raise InvalidVolume('sample count out of range')
        if self.pairs + count > MAX_VOLUME_SAMPLES:
            raise InvalidVolume('too many samples in volume')
        if self.slots + count > MAX_VOLUME_SLOTS:
            raise InvalidVolume('total slots over volume limit')
        for _ in range(count):
            raw = self._i32()
            standard = self._i32()
            if not -RAW_RANGE <= raw <= RAW_RANGE:
                raise InvalidVolume('raw reading outside supported range')
            if abs(standard) > MAX_STANDARD_READING:
                raise InvalidVolume('standard reading outside supported range')
            self.pairs += 1
            self.slots += 1
            if raw < 0:
                self.negative += 1
            else:
                self.nonnegative += 1
            # Ending an ordinary data segment does not break a run; only a
            # gap segment or a non-exceeding sample resets the streak.
            for index, (gain, bias, tolerance) in enumerate(self.profiles):
                streak_length, first_slot, reached = self.streaks[index]
                out_of_tolerance = abs(raw * gain + bias - standard) > tolerance
                if out_of_tolerance:
                    if streak_length == 0:
                        first_slot = self.slots
                    streak_length += 1
                    if streak_length >= self.run and not reached:
                        # Freeze the start slot of the first qualifying run;
                        # later breaks never change the reported verdict.
                        reached = True
                    self.streaks[index] = [streak_length, first_slot, reached]
                else:
                    # A non-exceeding sample breaks the current run but keeps
                    # any earlier qualifying run's start slot and verdict.
                    self.streaks[index] = [0, first_slot, reached]

    def _gap_segment(self):
        empty = self._u32()
        if empty == 0:
            raise InvalidVolume('gap segment must declare a positive slot count')
        if self.missing + empty > MAX_VOLUME_SLOTS or self.slots + empty > MAX_VOLUME_SLOTS:
            raise InvalidVolume('total slots over volume limit')
        self.missing += empty
        self.slots += empty
        # A declared outage breaks every current run, but a qualifying run
        # already seen in the volume keeps its verdict and start slot.
        for streak in self.streaks:
            streak[0] = 0

    def _trailer(self):
        profile_index = self._u8()
        total = self._u32()
        if self.pairs < 1:
            raise InvalidVolume('volume contains no reading pairs')
        if not 0 <= profile_index < len(self.profiles):
            raise InvalidVolume('trailer profile index out of range')
        if total == 0 or total > MAX_VOLUME_SLOTS or total != self.slots:
            raise InvalidVolume('trailer total does not match received slots')
        self._expect_closed()
        return self._decision(profile_index)

    def _expect_closed(self):
        # The contract requires the writer to shut the write end after the
        # trailer. Any byte after E is an invalid volume; waiting for EOF also
        # guarantees the reply is not emitted against a still-open device.
        while True:
            if self.offset < len(self.buffer):
                raise InvalidVolume('trailing data after volume trailer')
            if self.eof:
                return
            try:
                self._fill(1)
            except IncompleteVolume:
                # A clean hang-up here is the required close, not truncation.
                return

    def _decision(self, profile_index):
        _streak_length, first_run, reached = self.streaks[profile_index]
        if reached:
            decision = 'hold'
            first = first_run
        else:
            first = None
            if self.negative >= self.coverage and self.nonnegative >= self.coverage:
                decision = 'release'
            else:
                decision = 'repeat'
        return {
            'volume': {
                'profile': profile_index,
                'pairs': self.pairs,
                'missing': self.missing,
            },
            'decision': decision,
            'first_run': first,
        }


class Worker:
    def __init__(self, entry, revision, gain, bias, timeout=TIMEOUT, on_spawn=None):
        self.revision = revision
        # The calibration parameters this worker was spawned with; a revocable
        # capture accepted under this calibration snapshots them to spawn its
        # own private worker of the same active revision.
        self.gain = gain
        self.bias = bias
        self.active = 0
        self.batch_refs = 0
        self.lock = Lock()
        self._on_close = None
        parent, child = socket.socketpair()
        # Both ends stay close-on-exec so a later worker's Popen can never
        # inherit an earlier worker's socketpair; only the explicitly passed
        # child descriptor reaches the new subprocess.
        parent.set_inheritable(False)
        child.set_inheritable(False)
        self.socket, self.process = parent, None
        self.stream = parent.makefile('rwb')
        parent.settimeout(timeout)
        try:
            args = [sys.executable, '-B', str(entry), str(child.fileno()), str(revision), str(gain), str(bias)]
            # pass_fds exposes just this one descriptor to the child while
            # close_fds seals every other (older worker) socket across exec.
            self.process = subprocess.Popen(args, close_fds=True, pass_fds=(child.fileno(),))
        finally:
            child.close()
        # The child process now exists even if the readiness handshake below
        # blocks, so register immediately for reliable shutdown cleanup.
        if on_spawn is not None:
            on_spawn(self)
        try:
            message = take(self.stream)
            if message != {'ready': revision}:
                raise Rejected('candidate rejected its calibration')
        except BaseException:
            self.close()
            raise

    def read(self, value):
        with self.lock:
            put(self.stream, {'raw': value})
            reply = take(self.stream)
        return {'revision': self.revision, 'worker_pid': self.process.pid, 'corrected': reply['corrected']}

    def close(self):
        if self._on_close is not None:
            self._on_close(self)
        self.stream.close()
        self.socket.close()
        if self.process is not None:
            try:
                # A short grace period keeps the trial verdict within the
                # three-second budget; a live candidate is terminated promptly.
                self.process.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=2)


class TrialState:
    def __init__(self, revision, gain, bias, checks):
        self.revision = revision
        self.gain = gain
        self.bias = bias
        self.checks = checks
        self.event = Event()
        self.deadline = time.monotonic() + TRIAL_TIMEOUT
        self.result = None
        self.passed = False
        self.promoted_worker = None
        self.thread = None


class Batch:
    def __init__(self, ident, size, revision, registered_worker, trial_state):
        self.id = ident
        self.remaining = size
        self.revision = revision
        self.registered_worker = registered_worker
        self.trial_state = trial_state
        self.worker = None
        self.cancelled = False


class Normalizer:
    def __init__(self, worker_entry):
        self.entry = worker_entry
        self.lock = Lock()
        # Separate lock for the worker registry so a Worker closing itself
        # while the state lock is held cannot deadlock.
        self._workers_lock = Lock()
        # Every living worker, including a candidate still blocking on its
        # readiness handshake, so shutdown can terminate it without races.
        self.workers = set()
        self.current = self._spawn(1, 1, 0)
        self.retired = None
        self.trial = None
        self.reservations = {}
        self.next_reserve_id = 1
        # Only one LQ01 volume is ingested service-wide at a time. The flag is
        # held only across FIFO setup/teardown; the blocking volume read runs
        # without it so status/raw sessions are never stalled.
        self.audit_busy = False
        # Back-reference to the durable store in --store mode; the hot-update
        # path consults it so a calibration revision application can be turned
        # away with ``capture busy`` while a revocable ticket is open.
        self.store = None

    def _spawn(self, revision, gain, bias, timeout=TIMEOUT):
        return Worker(self.entry, revision, gain, bias, timeout, on_spawn=self._track_worker)

    def _track_worker(self, worker):
        worker._on_close = self._untrack_worker
        with self._workers_lock:
            self.workers.add(worker)

    def _untrack_worker(self, worker):
        with self._workers_lock:
            self.workers.discard(worker)

    # ---- worker lending / retirement -------------------------------------------------

    @contextmanager
    def loan_worker(self, worker):
        with self.lock:
            worker.active += 1
        try:
            yield worker
        finally:
            with self.lock:
                worker.active -= 1
                self._retire_check(worker)

    def _retire_check(self, worker):
        if self.retired is worker and not worker.active and not worker.batch_refs:
            self.retired = None
            worker.close()

    # ---- message dispatch ------------------------------------------------------------

    def dispatch(self, message, session):
        if message.keys() == {'raw'}:
            return self.reading(message)
        if 'reserve' in message:
            return self.reserve(session, message)
        if 'audit_fifo' in message:
            return self.audit(session, message)
        if message == {'status': True}:
            return self.status()
        return self.replace(message)

    def reading(self, message):
        value = message['raw']
        if type(value) is not int or not -1_000_000 <= value <= 1_000_000:
            raise Rejected('raw measurement outside supported range')
        with self.lock:
            worker = self.current
        with self.loan_worker(worker) as loaned:
            return loaned.read(value)

    def status(self):
        with self.lock:
            return {'revision': self.current.revision, 'worker_pid': self.current.process.pid}

    # ---- LQ01 volume audit -------------------------------------------------------------

    def audit(self, session, message):
        validated = valid_audit_request(message)
        if validated is None:
            return {'error': 'invalid audit request'}
        fifo_path, profiles, run, coverage = validated
        if not readable_fifo(fifo_path):
            return {'error': 'invalid audit request'}
        with self.lock:
            if self.audit_busy:
                return {'error': 'audit busy'}
            self.audit_busy = True
        # Opened non-blocking so a missing writer can never stall the session;
        # the parser polls the descriptor and EOF means the device closed.
        try:
            fd = os.open(fifo_path, os.O_RDONLY | os.O_NONBLOCK)
        except OSError:
            with self.lock:
                self.audit_busy = False
            return {'error': 'invalid audit request'}
        try:
            reader = VolumeReader(fd, profiles, run, coverage, session)
            try:
                return reader.parse()
            except IncompleteVolume:
                return {'error': 'incomplete volume'}
            except InvalidVolume:
                return {'error': 'invalid volume'}
            except EOFError:
                # The operator session disconnected while the volume was in
                # flight; there is no receipt to send and the slot frees below.
                return {'error': 'audit session closed'}
        finally:
            os.close(fd)
            with self.lock:
                self.audit_busy = False

    # ---- hot replacement -------------------------------------------------------------

    def replace(self, message):
        fields = ('revision', 'gain', 'bias')
        known = set(fields)
        if message.keys() not in (known, known | {'checks'}):
            raise Rejected('a replacement needs integer revision, gain and bias')
        if any(type(message[key]) is not int for key in fields):
            raise Rejected('a replacement needs integer revision, gain and bias')
        revision, gain, bias = (message[field] for field in fields)
        if not 0 < revision <= MAX_REVISION or not -32 <= gain <= 32 or not -10000 <= bias <= 10000:
            raise Rejected('calibration fields outside supported range')
        if self.store is not None and self.store.calibration_update_busy():
            # A revocable capture (and its winding-down computation) owns the
            # extra worker slot; publishing a new calibration now could push the
            # live-worker count past two or race the ticket's snapshot.
            return {'error': 'capture busy'}
        if 'checks' not in message:
            return self.replace_legacy(revision, gain, bias)
        checks = valid_checks(message['checks'])
        if checks is None:
            return {'error': 'invalid checks'}
        return self.start_trial(revision, gain, bias, checks)

    def replace_legacy(self, revision, gain, bias):
        with self.lock:
            if self.trial is not None:
                return {'error': 'trial in progress'}
            if revision <= self.current.revision:
                raise Rejected('calibration revision is stale')
            if self.retired is not None:
                raise Rejected('previous worker is still draining')
            candidate = self._spawn(revision, gain, bias)
            self._promote(candidate)
            return {'revision': revision, 'worker_pid': candidate.process.pid}

    def start_trial(self, revision, gain, bias, checks):
        state = TrialState(revision, gain, bias, checks)
        with self.lock:
            if self.trial is not None:
                return {'error': 'trial in progress'}
            if revision <= self.current.revision:
                raise Rejected('calibration revision is stale')
            if self.retired is not None:
                raise Rejected('previous worker is still draining')
            self.trial = state
        state.thread = threading.Thread(target=self._run_trial, args=(state,), daemon=True)
        state.thread.start()
        state.event.wait(TRIAL_TIMEOUT + 4.0)
        return state.result if state.result is not None else {'error': 'candidate checks failed'}

    def _run_trial(self, state):
        candidate = None
        try:
            try:
                candidate = self._spawn(
                    state.revision, state.gain, state.bias,
                    timeout=max(0.1, state.deadline - time.monotonic()),
                )
            except Exception:
                self._finish_trial(state, {'error': 'candidate checks failed'})
                return
            if time.monotonic() >= state.deadline:
                candidate.close()
                self._finish_trial(state, {'error': 'candidate checks failed'})
                return
            try:
                for raw, expected in state.checks:
                    remaining = state.deadline - time.monotonic()
                    if remaining <= 0:
                        raise TrialFailed
                    candidate.socket.settimeout(remaining)
                    put(candidate.stream, {'raw': raw})
                    reply = take(candidate.stream)
                    if type(reply) is not dict:
                        raise TrialFailed
                    corrected = reply.get('corrected')
                    if type(corrected) is not int or corrected != expected:
                        raise TrialFailed
            except (Rejected, EOFError, OSError, ValueError, TrialFailed):
                candidate.close()
                candidate = None
                self._finish_trial(state, {'error': 'candidate checks failed'})
                return
            with self.lock:
                promoted = candidate
                self._promote(promoted)
                candidate = None
                result = {'revision': state.revision, 'worker_pid': promoted.process.pid}
            state.passed = True
            state.promoted_worker = promoted
            self._finish_trial(state, result)
        except Exception:
            if candidate is not None:
                candidate.close()
            self._finish_trial(state, {'error': 'candidate checks failed'})

    def _promote(self, candidate):
        old = self.current
        self.current = candidate
        if old.active or old.batch_refs:
            self.retired = old
        else:
            old.close()

    def _finish_trial(self, state, result):
        with self.lock:
            if self.trial is state:
                self.trial = None
            state.result = result
        state.event.set()

    # ---- reservations ----------------------------------------------------------------

    def reserve(self, session, message):
        if message.keys() != {'reserve', 'revision'}:
            return {'error': 'invalid reserve'}
        n, revision = message['reserve'], message['revision']
        if type(n) is not int or type(revision) is not int:
            return {'error': 'invalid reserve'}
        if not 1 <= n <= MAX_RESERVE_ROWS or not 0 < revision <= MAX_REVISION:
            return {'error': 'invalid reserve'}
        with self.lock:
            if self.trial is None or self.trial.revision != revision:
                return {'error': 'no trial'}
            if self._reservation_count() >= RESERVE_LIMIT:
                return {'error': 'reservations full'}
            batch = Batch(self.next_reserve_id, n, revision, self.current, self.trial)
            self.next_reserve_id += 1
            self.current.batch_refs += 1
            self.reservations[batch.id] = batch
            session.batch = batch
            return {'reserved': n, 'revision': revision}

    def _reservation_count(self):
        return sum(1 for batch in self.reservations.values() if not batch.cancelled)

    def handle_batch_raw(self, session, batch, message):
        value = message.get('raw') if message.keys() == {'raw'} else None
        if type(value) is not int or not -1_000_000 <= value <= 1_000_000:
            # A parseable but illegal reading still occupies one row of the batch.
            with self.lock:
                self._consume_row(batch)
            return {'error': 'raw measurement outside supported range'}
        worker = self._await_batch_worker(session, batch)
        if worker is None:
            return {'error': 'batch cancelled'}
        with self.loan_worker(worker) as loaned:
            reply = loaned.read(value)
        with self.lock:
            self._consume_row(batch)
        return reply

    def _await_batch_worker(self, session, batch):
        with self.lock:
            state = self.trial
            if batch.cancelled:
                return None
            if state is None or state.revision != batch.revision or batch.worker is not None:
                return self._pin_worker(batch)
            event = state.event
        while not event.is_set():
            if event.wait(TRIAL_POLL):
                break
            # A sender may shut its write direction while rows are parked for
            # the trial; cancel promptly even with a half-line already buffered.
            if session._peer_closed_raw():
                with self.lock:
                    self._cancel_batch(batch)
                return None
        with self.lock:
            if batch.cancelled:
                return None
        if session._peer_closed_raw():
            with self.lock:
                self._cancel_batch(batch)
            return None
        with self.lock:
            if batch.cancelled:
                return None
            return self._pin_worker(batch)

    def _pin_worker(self, batch):
        if batch.worker is not None:
            return batch.worker
        # A batch registered during a trial uses the exact worker promoted by
        # that trial when it passed; on rejection (or a missing verdict) it
        # stays on the worker that was active at registration time. The choice
        # never depends on whatever revision happens to be current later.
        state = batch.trial_state
        if state is not None and state.passed and state.promoted_worker is not None:
            chosen = state.promoted_worker
            batch.registered_worker.batch_refs -= 1
            chosen.batch_refs += 1
            self._retire_check(batch.registered_worker)
        else:
            chosen = batch.registered_worker
        batch.worker = chosen
        return chosen

    def _consume_row(self, batch):
        batch.remaining -= 1
        if batch.remaining == 0:
            self._release_batch(batch)

    def _release_batch(self, batch):
        if self.reservations.pop(batch.id, None) is None:
            return
        worker = batch.worker if batch.worker is not None else batch.registered_worker
        worker.batch_refs -= 1
        self._retire_check(worker)

    def _cancel_batch(self, batch):
        if batch.id in self.reservations:
            batch.cancelled = True
            self._release_batch(batch)

    def cancel_batch(self, batch):
        with self.lock:
            self._cancel_batch(batch)

    def close(self):
        # Terminate every worker process, including a candidate still blocked
        # in its readiness handshake that never reached the trial state.
        with self._workers_lock:
            workers = list(self.workers)
            self.workers.clear()
        for worker in workers:
            worker.close()


def parse_crash_spec(spec):
    match = CRASH_SPEC_RE.match(spec)
    if match is None:
        raise ValueError(f'invalid --crash-at specification: {spec!r}')
    return match.group('kind'), int(match.group('num')), match.group('phase')


class CaptureTicket:
    """One revocable capture accepted by ``capture_start``.

    The ticket identity is a process-local monotonic positive integer.  The
    ticket keeps the single most recently accepted capture; accepting a newer
    ticket retires this one to ``unknown capture``.  State transitions are
    guarded by the owning ``Store.lock``; the worker computation itself runs on
    a dedicated thread (and a private worker process) outside that lock.

    States:

    * ``pending``   - accepted; the worker call is running (or queued/spawning)
    * ``committed`` - the durable receipt is appended and fsynced
    * ``cancelled`` - ``capture_cancel`` won the commit race
    * ``failed``    - the worker computation failed; the sequence is reusable
    """

    PENDING = 'pending'
    COMMITTED = 'committed'
    CANCELLED = 'cancelled'
    FAILED = 'failed'

    def __init__(self, ticket_id, seq, value, calibration):
        self.tid = ticket_id
        self.seq = seq
        self.value = value
        self.calibration = calibration  # (revision, gain, bias) at acceptance
        self.state = self.PENDING
        self.receipt = None
        self.thread = None
        self.worker = None


class Store:
    """Durable, restart-safe capture receipt log with archive windows.

    All committed state lives in one atomically replaced JSON snapshot inside
    ``directory`` (plus a transient ``store.json.tmp`` that is renamed away on
    every commit).  The logical size of the directory therefore stays well
    under the 96 KiB bound even at the 512-record capacity.
    """

    def __init__(self, directory, crash_specs=(), normalizer=None):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.dir / STORE_STATE_FILE
        self.tmp_path = self.dir / STORE_TMP_FILE
        self.crashes = [parse_crash_spec(spec) for spec in crash_specs]
        self.normalizer = normalizer
        # Back-reference to the removable-medium vault in --vault mode; the
        # archive ack path consults it so quota is only released once every
        # pair of media can rebuild the exact window being confirmed.
        self.vault = None
        self.lock = Lock()
        # Sequence numbers whose capture computation/commit is still in flight.
        self.inflight = set()
        # Revocable capture tickets.  Only the most recently accepted ticket
        # is retained; the counter is monotonic for the life of the process so
        # ticket numbers are never reused.  Tickets are intentionally not
        # persisted: after a restart the durable records reconcile retries via
        # the original ``capture`` command.
        self.ticket_counter = 0
        self.ticket = None
        # Every sequence <= archived_through has been acknowledged and purged.
        self.archived_through = 0
        # The most recently acknowledged window [F, T], kept so a duplicate
        # ack of that exact window can return the original result.
        self.last_ack = None
        # The one open (unacknowledged) archive window, or None.
        self.window = None  # {'f': F, 't': T, 'd': delivered_through}
        # Committed receipts in ascending seq, covering exactly the contiguous
        # range [archived_through + 1, tail].
        self.records = []
        self._load()
        # A temp file can only survive a kill outside the defined crash points
        # (or a failed write); it is never committed state and is removed.
        try:
            self.tmp_path.unlink()
        except FileNotFoundError:
            pass

    # ---- persistence -----------------------------------------------------------------

    def _load(self):
        if not self.state_path.exists():
            return
        with self.state_path.open('r', encoding='utf-8') as handle:
            data = json.load(handle)
        if type(data) is not dict or data.get('version') != 1:
            raise Rejected('corrupt store state file')
        self.archived_through = int(data.get('archived_through', 0))
        last_ack = data.get('last_ack')
        if type(last_ack) is list and len(last_ack) == 2 and all(type(x) is int for x in last_ack):
            self.last_ack = [last_ack[0], last_ack[1]]
        window = data.get('window')
        if type(window) is dict and all(key in window for key in ('f', 't', 'd')):
            self.window = {'f': int(window['f']), 't': int(window['t']), 'd': int(window['d'])}
        records = []
        for row in data.get('records', []):
            records.append({
                'n': int(row['n']), 'v': int(row['v']),
                'r': int(row['r']), 'c': int(row['c']),
            })
        records.sort(key=lambda row: row['n'])
        self.records = records

    def _state_dict(self):
        return {
            'version': 1,
            'archived_through': self.archived_through,
            'last_ack': self.last_ack,
            'window': self.window,
            'records': self.records,
        }

    def _persist_locked(self):
        """Atomically and durably replace the snapshot. Caller holds self.lock."""
        payload = json.dumps(self._state_dict(), separators=(',', ':'), ensure_ascii=False)
        with self.tmp_path.open('w', encoding='utf-8') as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(self.tmp_path, self.state_path)
        directory_fd = os.open(self.dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    def _crash_point(self, kind, number, phase):
        for crash_kind, crash_num, crash_phase in self.crashes:
            if crash_kind == kind and crash_num == number and crash_phase == phase:
                sys.stderr.write(
                    f'[store] crash-at {kind}:{number}:{phase}: SIGKILL front end\n')
                sys.stderr.flush()
                os.kill(os.getpid(), signal.SIGKILL)
                # SIGKILL is unblockable and terminates immediately; this only
                # runs if the signal delivery somehow did not kill the process.
                time.sleep(5)
                raise RuntimeError('SIGKILL crash point did not terminate the process')

    # ---- dispatch --------------------------------------------------------------------

    @classmethod
    def is_store_message(cls, message):
        return isinstance(message, dict) and any(key in message for key in STORE_KEYS)

    def dispatch(self, message):
        if TICKET_START_KEY in message:
            return self.capture_start(message)
        if TICKET_RESULT_KEY in message:
            return self.capture_result(message)
        if TICKET_CANCEL_KEY in message:
            return self.capture_cancel(message)
        if 'capture' in message:
            return self.capture(message)
        if 'archive_open' in message:
            return self.archive_open(message)
        if 'archive_page' in message:
            return self.archive_page(message)
        if 'archive_ack' in message:
            return self.archive_ack(message)
        return {'error': 'invalid store request'}

    def calibration_update_busy(self):
        """Whether a hot calibration application must be refused right now.

        A revocable ticket owns one private worker for its lifetime; while it is
        pending, or while a cancelled ticket's worker call is still winding
        down (the stall may only end when the peer releases the worker), a new
        calibration version would compete for the two-worker budget and for
        the ticket's accepted calibration snapshot.
        """
        ticket = self.ticket
        if ticket is None:
            return False
        if ticket.state == CaptureTicket.PENDING:
            return True
        thread = ticket.thread
        if ticket.state == CaptureTicket.CANCELLED and thread is not None and thread.is_alive():
            return True
        return False

    @staticmethod
    def _valid_ticket_id(value):
        return type(value) is int and value >= 1

    @staticmethod
    def _receipt(row):
        return {'seq': row['n'], 'raw': row['v'],
                'revision': row['r'], 'corrected': row['c']}

    def window_records_locked(self):
        """The committed receipts of the open window. Caller holds self.lock."""
        window = self.window
        if window is None:
            return []
        base = self.archived_through
        return self.records[window['f'] - base - 1:window['t'] - base]

    # ---- capture ---------------------------------------------------------------------

    def capture(self, message):
        if set(message) != {'capture', 'raw'}:
            return {'error': 'invalid store request'}
        number, value = message['capture'], message['raw']
        if type(number) is not int or type(value) is not int:
            return {'error': 'invalid store request'}
        if not 1 <= number <= MAX_SEQ or not -RAW_RANGE <= value <= RAW_RANGE:
            return {'error': 'invalid store request'}

        with self.lock:
            if number <= self.archived_through:
                return {'error': 'already archived'}
            index = number - self.archived_through - 1
            if 0 <= index < len(self.records) and self.records[index]['n'] == number:
                row = self.records[index]
                if row['v'] == value:
                    # Durable retry of a still-pending receipt: return the exact
                    # original worker result without recomputing.
                    return self._receipt(row)
                return {'error': 'sequence conflict'}
            tail = self.records[-1]['n'] if self.records else self.archived_through
            if number != tail + 1:
                return {'error': 'sequence gap'}
            if len(self.records) >= STORE_CAPACITY:
                return {'error': 'store full'}
            if number in self.inflight:
                return {'error': 'capture busy'}
            ticket = self.ticket
            if (ticket is not None and ticket.seq == number
                    and ticket.state == CaptureTicket.PENDING):
                # A revocable capture still owns this sequence; a plain retry
                # for the same number observes the same busy symptom as a
                # computing capture.  A cancelled ticket has released the
                # sequence (its late result is discarded by the ticket thread).
                return {'error': 'capture busy'}
            self.inflight.add(number)

        try:
            try:
                computed = self.normalizer.reading({'raw': value})
            except (Rejected, EOFError, OSError, KeyError):
                # The worker (or its framing) failed: no receipt is committed
                # and the sequence stays reusable.
                return {'error': 'worker unavailable'}

            # Fault injection point: worker result is known, the reading is
            # not committed yet.
            self._crash_point('capture', number, 'before')

            row = {
                'n': number,
                'v': value,
                'r': computed['revision'],
                'c': computed['corrected'],
            }
            with self.lock:
                self.records.append(row)
                self._persist_locked()
            # Fault injection point: the commit is durable, the reply is not
            # sent yet.
            self._crash_point('capture', number, 'after')
            return self._receipt(row)
        finally:
            with self.lock:
                self.inflight.discard(number)

    # ---- revocable capture tickets ---------------------------------------------------

    def _validate_start(self, message):
        """Validate ``{"capture_start":[N,V]}``; return ``(N, V)`` or None."""
        if set(message) != {TICKET_START_KEY}:
            return None
        spec = message[TICKET_START_KEY]
        if type(spec) is not list or len(spec) != 2:
            return None
        number, value = spec
        if type(number) is not int or type(value) is not int:
            return None
        if not 1 <= number <= MAX_SEQ or not -RAW_RANGE <= value <= RAW_RANGE:
            return None
        return number, value

    def capture_start(self, message):
        validated = self._validate_start(message)
        if validated is None:
            return {'error': 'invalid store request'}
        number, value = validated

        with self.lock:
            # The sequence/quota/conflict rules are exactly those of capture;
            # whenever the original command would answer with an existing
            # receipt or a hard error, capture_start returns that same result.
            if number <= self.archived_through:
                return {'error': 'already archived'}
            index = number - self.archived_through - 1
            if 0 <= index < len(self.records) and self.records[index]['n'] == number:
                row = self.records[index]
                if row['v'] == value:
                    return self._receipt(row)
                return {'error': 'sequence conflict'}
            tail = self.records[-1]['n'] if self.records else self.archived_through
            if number != tail + 1:
                return {'error': 'sequence gap'}
            if len(self.records) >= STORE_CAPACITY:
                return {'error': 'store full'}
            if number in self.inflight:
                return {'error': 'capture busy'}
            current_ticket = self.ticket
            if current_ticket is not None:
                if current_ticket.state == CaptureTicket.PENDING:
                    # Only one not-yet-closed ticket is accepted service-wide.
                    return {'error': 'capture busy'}
                if (current_ticket.state == CaptureTicket.CANCELLED
                        and current_ticket.thread is not None
                        and current_ticket.thread.is_alive()):
                    # The previous cancellation's worker call has not finished
                    # winding down (e.g. the worker is still parked on a half
                    # reply); spawning another ticket worker would threaten the
                    # two-live-worker ceiling.
                    return {'error': 'capture busy'}
            normalizer = self.normalizer
            if normalizer is not None and (
                    normalizer.trial is not None or normalizer.retired is not None):
                # A verified trial owns a candidate worker and a previous
                # generation may still be draining on the retired worker; the
                # extra ticket worker is refused until those settle.
                return {'error': 'capture busy'}
            # Snapshot the calibration active at acceptance.  The ticket's
            # private worker is spawned with exactly this revision/gain/bias
            # and the configured --worker entry supplies the real result.
            if normalizer is not None:
                with normalizer.lock:
                    active = normalizer.current
                    calibration = (active.revision, active.gain, active.bias)
            else:
                calibration = (1, 1, 0)
            self.ticket_counter += 1
            ticket = CaptureTicket(self.ticket_counter, number, value, calibration)
            self.ticket = ticket

        thread = threading.Thread(
            target=self._run_capture_ticket, args=(ticket,), daemon=True)
        ticket.thread = thread
        thread.start()
        return {'started': ticket.tid}

    def capture_result(self, message):
        if set(message) != {TICKET_RESULT_KEY} or not self._valid_ticket_id(
                message.get(TICKET_RESULT_KEY)):
            return {'error': 'invalid store request'}
        ticket_id = message[TICKET_RESULT_KEY]
        with self.lock:
            ticket = self.ticket
            if ticket is None or ticket.tid != ticket_id:
                # Unknown id, an id replaced by a newer accepted ticket, or an
                # id from before a restart (tickets are process-local).
                return {'error': 'unknown capture'}
            if ticket.state == CaptureTicket.PENDING:
                return {'pending': True}
            if ticket.state == CaptureTicket.COMMITTED:
                return ticket.receipt
            if ticket.state == CaptureTicket.CANCELLED:
                return {'error': 'capture cancelled'}
            return {'error': 'worker unavailable'}

    def capture_cancel(self, message):
        if set(message) != {TICKET_CANCEL_KEY} or not self._valid_ticket_id(
                message.get(TICKET_CANCEL_KEY)):
            return {'error': 'invalid store request'}
        ticket_id = message[TICKET_CANCEL_KEY]
        with self.lock:
            ticket = self.ticket
            if ticket is None or ticket.tid != ticket_id:
                return {'error': 'unknown capture'}
            if ticket.state == CaptureTicket.CANCELLED:
                # Idempotent replay of the cancellation verdict.
                return {'cancelled': ticket.tid}
            if ticket.state in (CaptureTicket.COMMITTED, CaptureTicket.FAILED):
                # The durable commit (or the worker failure) already closed it.
                return {'error': 'capture finished'}
            # Cancel wins the race against the ticket's durable commit: the
            # runner re-checks this state under the same lock before appending.
            ticket.state = CaptureTicket.CANCELLED
            return {'cancelled': ticket.tid}

    def _run_capture_ticket(self, ticket):
        """Background worker call + commit race for one accepted ticket."""
        worker = None
        try:
            normalizer = self.normalizer
            revision, gain, bias = ticket.calibration
            if normalizer is None:
                raise RuntimeError('no normalizer configured')
            # A private worker for this ticket isolates a stalled half-reply
            # from the active worker and its serialized request stream (which
            # registered batches and ordinary raw sessions keep using).
            worker = normalizer._spawn(revision, gain, bias)
            ticket.worker = worker
            try:
                computed = worker.read(ticket.value)
            except (Rejected, EOFError, OSError, KeyError, ValueError):
                with self.lock:
                    if ticket.state == CaptureTicket.PENDING:
                        ticket.state = CaptureTicket.FAILED
                return
            corrected = computed.get('corrected') if type(computed) is dict else None
            result_revision = computed.get('revision') if type(computed) is dict else None
            if type(corrected) is not int or type(result_revision) is not int:
                with self.lock:
                    if ticket.state == CaptureTicket.PENDING:
                        ticket.state = CaptureTicket.FAILED
                return
            row = {
                'n': ticket.seq,
                'v': ticket.value,
                'r': result_revision,
                'c': corrected,
            }
            with self.lock:
                if ticket.state == CaptureTicket.CANCELLED:
                    # Cancellation won: this late answer is never committed and
                    # cannot be matched to any other request.
                    return
                if ticket.state != CaptureTicket.PENDING:
                    return
                self.records.append(row)
                self._persist_locked()
                ticket.receipt = self._receipt(row)
                ticket.state = CaptureTicket.COMMITTED
        except Exception:
            with self.lock:
                if ticket.state == CaptureTicket.PENDING:
                    ticket.state = CaptureTicket.FAILED
        finally:
            if worker is not None:
                try:
                    worker.close()
                except Exception:
                    pass

    # ---- archive windows --------------------------------------------------------------

    def archive_open(self, message):
        if set(message) != {'archive_open'} or message['archive_open'] is not True:
            return {'error': 'invalid store request'}
        with self.lock:
            if self.window is not None:
                # An unacknowledged window is fixed for the life of the
                # logical archiver and is never widened by new captures or a
                # process restart.
                return {'from': self.window['f'], 'through': self.window['t']}
            tail = self.records[-1]['n'] if self.records else self.archived_through
            if tail <= self.archived_through:
                return {'empty': True}
            first = self.archived_through + 1
            through = tail
            self.window = {'f': first, 't': through, 'd': first - 1}
            self._persist_locked()
            return {'from': first, 'through': through}

    def archive_page(self, message):
        if set(message) != {'archive_page'}:
            return {'error': 'invalid store request'}
        spec = message['archive_page']
        if type(spec) is not list or len(spec) != 4:
            return {'error': 'invalid store request'}
        first, through, after, limit = spec
        if any(type(item) is not int for item in (first, through, after, limit)):
            return {'error': 'invalid store request'}
        if not (1 <= first <= through <= MAX_SEQ):
            return {'error': 'invalid store request'}
        if not 1 <= limit <= MAX_ARCHIVE_PAGE:
            return {'error': 'invalid store request'}
        if not first - 1 <= after <= through:
            return {'error': 'invalid store request'}

        with self.lock:
            window = self.window
            if window is None or (first, through) != (window['f'], window['t']):
                return {'error': 'unknown window'}
            # The persisted delivery frontier is the contiguous prefix already
            # handed out (window['d']).  A cursor beyond it skips unissued rows.
            if after > window['d']:
                return {'error': 'page gap'}

            end = min(after + limit, through)
            rows = []
            for number in range(after + 1, end + 1):
                index = number - self.archived_through - 1
                if 0 <= index < len(self.records):
                    row = self.records[index]
                    if row['n'] == number:
                        rows.append(self._receipt(row))
            if end > window['d']:
                window['d'] = end
                # Delivery progress is durable before the page reply goes out.
                self._persist_locked()
            return {'rows': rows}

    def archive_ack(self, message):
        if set(message) != {'archive_ack'}:
            return {'error': 'invalid store request'}
        spec = message['archive_ack']
        if type(spec) is not list or len(spec) != 2:
            return {'error': 'invalid store request'}
        first, through = spec
        if type(first) is not int or type(through) is not int:
            return {'error': 'invalid store request'}
        if not 1 <= first <= through <= MAX_SEQ:
            return {'error': 'invalid store request'}

        with self.lock:
            window = self.window
            if window is not None and first == window['f'] and through == window['t']:
                if window['d'] < window['t']:
                    return {'error': 'archive incomplete'}
                vault = self.vault
                if vault is not None:
                    payload = _encode_window_payload(self.window_records_locked())
                    if payload is None or not vault.protection_ok(
                            (first, through), hashlib.sha256(payload).digest()):
                        # Releasing the originals is only safe once every pair
                        # of media can rebuild this exact window image; the
                        # verdict uses whatever the media hold right now.
                        return {'error': 'vault unprotected'}
                # Durable archival commit: advance the watermark, release the
                # whole window's quota and purge its receipts from the snapshot.
                self.archived_through = through
                self.last_ack = [first, through]
                self.window = None
                self.records = [row for row in self.records if row['n'] > through]
                self._persist_locked()
                committed_through = through
            elif self.last_ack is not None and self.last_ack == [first, through]:
                # Idempotent retry of the most recently archived window; the
                # current (possibly newer) window is untouched.
                return {'archived_through': through}
            else:
                return {'error': 'unknown window'}

        self._crash_point('ack', committed_through, 'after')
        return {'archived_through': committed_through}


# ---- removable-medium vault ---------------------------------------------------

def _encode_window_payload(records):
    """Pack window records into the deterministic vault byte image.

    Each record is 16 bytes: raw (i32), revision (i32), corrected (i64), all
    little-endian; sequence numbers are implicit in the record order.  Returns
    None when a value exceeds what the medium format can represent.
    """
    payload = bytearray()
    for row in records:
        value, revision, corrected = row['v'], row['r'], row['c']
        if type(value) is not int or not INT32_MIN <= value <= INT32_MAX:
            return None
        if type(revision) is not int or not INT32_MIN <= revision <= INT32_MAX:
            return None
        if type(corrected) is not int or not INT64_MIN <= corrected <= INT64_MAX:
            return None
        payload += struct.pack('<i', value)
        payload += struct.pack('<i', revision)
        payload += struct.pack('<q', corrected)
    return bytes(payload)


def _vault_file_bytes(window, part, data_hash, chunk):
    """The exact on-medium image for one slot of one window."""
    first, through = window
    header = (VAULT_MAGIC
              + struct.pack('<III', first, through, through - first + 1)
              + bytes((part,))
              + struct.pack('<I', len(chunk))
              + data_hash)
    body = header + chunk
    return body + hashlib.sha256(body).digest()


def _parse_vault_file(data):
    """Parse one medium image; return its descriptor or None when invalid."""
    fixed = len(VAULT_MAGIC) + 12 + 1 + 4 + 32
    if len(data) < fixed + 32 or not data.startswith(VAULT_MAGIC):
        return None
    first, through, count = struct.unpack('<III', data[4:16])
    part = data[16]
    (chunk_len,) = struct.unpack('<I', data[17:21])
    data_hash = data[21:fixed]
    if len(data) != fixed + chunk_len + 32:
        return None
    if hashlib.sha256(data[:fixed + chunk_len]).digest() != data[fixed + chunk_len:]:
        return None
    if part >= VAULT_MEDIA or not 1 <= first <= through <= MAX_SEQ:
        return None
    if count != through - first + 1:
        return None
    # Every chunk (both halves and their XOR) spans exactly half the image.
    if chunk_len != count * VAULT_RECORD_SIZE // 2:
        return None
    return {'f': first, 't': through, 'n': count, 'part': part,
            'dhash': data_hash, 'chunk': data[fixed:fixed + chunk_len],
            'raw': data}


def _reconstruct_window(info_a, info_b):
    """Rebuild the full window byte image from two medium descriptors."""
    if info_a['dhash'] != info_b['dhash'] or info_a['part'] == info_b['part']:
        return None
    if info_a['n'] != info_b['n']:
        return None
    parts = {info_a['part']: info_a['chunk'], info_b['part']: info_b['chunk']}
    first_half = parts.get(0)
    second_half = parts.get(1)
    parity = parts.get(2)
    if first_half is not None and second_half is not None:
        image = first_half + second_half
    elif first_half is not None and parity is not None:
        image = first_half + bytes(x ^ y for x, y in zip(parity, first_half))
    elif second_half is not None and parity is not None:
        image = bytes(x ^ y for x, y in zip(parity, second_half)) + second_half
    else:
        return None
    if len(image) != info_a['n'] * VAULT_RECORD_SIZE:
        return None
    if hashlib.sha256(image).digest() != info_a['dhash']:
        return None
    return image


class Vault:
    """Erasure-coded removable-medium archive for one frozen window per group.

    Three trusted local directories (``--vault A B C``) each hold at most one
    file.  The window image is split into two halves; medium 0 holds the first
    half, medium 1 the second, medium 2 their XOR, so any two media rebuild
    the whole window.  Every request re-reads whatever the media hold right
    now: a missing directory, a torn file or a swapped blank disk simply makes
    that medium unusable for the request.  ``directories`` is None when the
    service runs without --vault; the object still answers vault requests so
    their error style stays consistent.
    """

    def __init__(self, directories, store=None):
        self.dirs = directories
        self.store = store
        self.lock = Lock()

    @classmethod
    def is_vault_message(cls, message):
        return isinstance(message, dict) and (
            'archive_vault' in message or 'vault_page' in message)

    def dispatch(self, message):
        if 'archive_vault' in message:
            return self.archive_vault(message)
        if 'vault_page' in message:
            return self.vault_page(message)
        return {'error': 'invalid vault request'}

    # ---- request validation ---------------------------------------------------

    @staticmethod
    def _window_spec(value):
        if type(value) is not list or len(value) != 2:
            return None
        first, through = value
        if type(first) is not int or type(through) is not int:
            return None
        if not 1 <= first <= through <= MAX_SEQ:
            return None
        return first, through

    @staticmethod
    def _page_spec(value):
        if type(value) is not list or len(value) != 4:
            return None
        first, through, after, limit = value
        if any(type(item) is not int for item in value):
            return None
        if not 1 <= first <= through <= MAX_SEQ:
            return None
        if not 1 <= limit <= MAX_ARCHIVE_PAGE:
            return None
        if not first - 1 <= after <= through:
            return None
        return first, through, after, limit

    # ---- medium scanning and writing -------------------------------------------

    def _slot_info(self, directory):
        """The parsed medium image in one directory, or None when unusable."""
        try:
            data = (directory / VAULT_FILE).read_bytes()
        except OSError:
            return None
        return _parse_vault_file(data)

    def _media(self):
        """One descriptor per configured medium (None for unusable ones)."""
        if self.dirs is None:
            return []
        return [self._slot_info(directory) for directory in self.dirs]

    def _write_medium(self, directory, content):
        """Replace the medium image in place and verify the landed bytes.

        The single file is rewritten in place (never via a full-size temp
        copy) so the medium's quiescent footprint stays one image even when a
        SIGKILL interrupts the write; a torn result fails its checksum and is
        ignored until a later transfer rewrites it.
        """
        path = directory / VAULT_FILE
        try:
            with path.open('wb') as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            return False
        try:
            return path.read_bytes() == content
        except OSError:
            return False

    # ---- archive_vault ---------------------------------------------------------

    def archive_vault(self, message):
        if set(message) != {'archive_vault'}:
            return {'error': 'invalid vault request'}
        window = self._window_spec(message['archive_vault'])
        if window is None:
            return {'error': 'invalid vault request'}
        store = self.store
        if store is None:
            # A vault-only reviewer front end has no source window to move.
            return {'error': 'unknown window'}
        with store.lock:
            current = store.window
            if current is None or (current['f'], current['t']) != window:
                return {'error': 'unknown window'}
            records = store.window_records_locked()
            payload = _encode_window_payload(records)
            if payload is None:
                # The window holds values the medium format cannot represent;
                # media and source window are left untouched.
                return {'error': 'vault unsupported'}
            # The store lock is held across the transfer so the frozen window
            # cannot be confirmed or otherwise change under the writes.
            with self.lock:
                return self._transfer_locked(window, payload)

    def _transfer_locked(self, window, payload):
        if self.dirs is None:
            return {'error': 'vault unavailable'}
        half = len(payload) // 2
        chunks = (payload[:half], payload[half:],
                  bytes(x ^ y for x, y in zip(payload[:half], payload[half:])))
        data_hash = hashlib.sha256(payload).digest()
        desired = [_vault_file_bytes(window, part, data_hash, chunk)
                   for part, chunk in enumerate(chunks)]
        media = self._media()
        for info in media:
            if info is None:
                continue
            if (info['f'], info['t']) != window or info['dhash'] != data_hash:
                # A medium still bound to another window (or to a different
                # image of this one) is never overwritten or mixed in.
                return {'error': 'vault mismatch'}
        good = 0
        for index, directory in enumerate(self.dirs):
            info = media[index]
            if info is not None and info['raw'] == desired[index]:
                # Idempotent resend: intact data stays and takes no extra share.
                good += 1
                continue
            if self._write_medium(directory, desired[index]):
                good += 1
        if good == VAULT_MEDIA:
            return {'vault': 'protected'}
        if good == VAULT_MEDIA - 1:
            return {'vault': 'degraded'}
        return {'error': 'vault unavailable'}

    # ---- vault_page --------------------------------------------------------------

    def vault_page(self, message):
        if set(message) != {'vault_page'}:
            return {'error': 'invalid vault request'}
        spec = self._page_spec(message['vault_page'])
        if spec is None:
            return {'error': 'invalid vault request'}
        first, through, after, limit = spec
        with self.lock:
            media = [info for info in self._media()
                     if info is not None and (info['f'], info['t']) == (first, through)]
            if not media:
                # Nothing here is bound to the requested window.
                return {'error': 'unknown window'}
            image = None
            if len(media) >= 2:
                for left in range(len(media)):
                    for right in range(left + 1, len(media)):
                        image = _reconstruct_window(media[left], media[right])
                        if image is not None:
                            break
                    if image is not None:
                        break
            if image is None:
                # Fewer than two media carry this window, or the pair at hand
                # cannot rebuild the requested page.
                return {'error': 'vault unavailable'}
            rows = []
            end = min(after + limit, through)
            for seq in range(after + 1, end + 1):
                offset = (seq - first) * VAULT_RECORD_SIZE
                raw, revision, corrected = struct.unpack_from('<iiq', image, offset)
                rows.append({'seq': seq, 'raw': raw,
                             'revision': revision, 'corrected': corrected})
            return {'rows': rows}

    # ---- ack protection check ------------------------------------------------------

    def protection_ok(self, window, data_hash):
        """Whether every pair of media rebuilds exactly this window image."""
        if self.dirs is None:
            return False
        with self.lock:
            media = []
            for directory in self.dirs:
                info = self._slot_info(directory)
                if (info is None or (info['f'], info['t']) != window
                        or info['dhash'] != data_hash):
                    return False
                media.append(info)
            return all(_reconstruct_window(media[i], media[j]) is not None
                       for i, j in ((0, 1), (0, 2), (1, 2)))


class Session(socketserver.BaseRequestHandler):
    timeout = TIMEOUT * 2

    def setup(self):
        self.connection = self.request
        self.connection.settimeout(self.timeout)
        # A write-only buffer; requests are read straight from the socket in
        # _read_message so no second reader can steal buffered bytes.
        self.wfile = self.connection.makefile('wb')
        self.batch = None

    def finish(self):
        try:
            self.wfile.close()
        except OSError:
            pass

    def handle(self):
        normalizer = self.server.normalizer
        store = getattr(self.server, 'store', None)
        vault = getattr(self.server, 'vault', None)
        batch = None
        prebuffer = b''
        while True:
            try:
                message, prebuffer = self._read_message(normalizer, batch, prebuffer)
            except (EOFError, Rejected, OSError):
                if batch is not None:
                    normalizer.cancel_batch(batch)
                return
            try:
                if batch is None and vault is not None and Vault.is_vault_message(message):
                    reply = vault.dispatch(message)
                elif batch is None and store is not None and Store.is_store_message(message):
                    reply = store.dispatch(message)
                elif batch is None:
                    reply = normalizer.dispatch(message, self)
                    batch = self.batch
                else:
                    reply = normalizer.handle_batch_raw(self, batch, message)
                    if batch.cancelled or batch.remaining == 0:
                        batch = None
                        self.batch = None
            except Rejected as exc:
                reply = {'error': str(exc)}
            except (EOFError, OSError) as exc:
                reply = {'error': f'worker unavailable: {type(exc).__name__}'}
            try:
                put(self.wfile, reply)
            except OSError:
                if batch is not None:
                    normalizer.cancel_batch(batch)
                return
            if batch is not None and batch.cancelled:
                return

    def _read_message(self, normalizer, batch, prebuffer):
        """One framed object via direct socket reads with a retained prebuffer.

        Inside a batch the deadline is the short poll interval. On every idle
        timeout the peer is probed for a write-shutdown so a disconnect cancels
        the reservation promptly, even while the trial is still undecided.
        """
        while True:
            if batch is not None:
                with normalizer.lock:
                    if batch.cancelled:
                        raise EOFError
                deadline = time.monotonic() + TRIAL_POLL
            else:
                deadline = time.monotonic() + TIMEOUT * 2
            try:
                return take_with_deadline(self.connection, deadline, prebuffer)
            except socket.timeout as exc:
                prebuffer = exc.args[0] if exc.args else b''
                if batch is None:
                    raise
                # After an idle timeout the kernel receive buffer holds no
                # unread byte, so an empty recv reliably means peer shutdown.
                if self._peer_closed_raw():
                    raise EOFError

    def _peer_closed_raw(self):
        self.connection.setblocking(False)
        try:
            try:
                return self.connection.recv(1, socket.MSG_PEEK) == b''
            except BlockingIOError:
                return False
        finally:
            self.connection.setblocking(True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('socket', type=Path)
    parser.add_argument('--worker', type=Path, default=Path(__file__).with_name('worker.py'))
    parser.add_argument('--store', type=Path, default=None,
                        help='persistent directory for the capture/archive handoff mode')
    parser.add_argument('--vault', nargs=3, metavar='DIR', default=None,
                        help='three trusted removable-medium directories for the '
                             'erasure-coded frozen-window vault')
    parser.add_argument('--crash-at', action='append', default=[], metavar='SPEC',
                        help='SIGKILL the front end at capture:N:before|after or ack:T:after; repeatable')
    args = parser.parse_args()
    for spec in args.crash_at:
        try:
            parse_crash_spec(spec)
        except ValueError as exc:
            parser.error(str(exc))
    vault_dirs = None
    if args.vault is not None:
        vault_dirs = [os.path.normpath(str(path)) for path in args.vault]
        if any(not os.path.isabs(path) for path in vault_dirs):
            parser.error('--vault directories must be absolute paths')
        if len(set(vault_dirs)) != 3:
            parser.error('--vault directories must be three different paths')
        vault_dirs = [Path(path) for path in vault_dirs]

    # A restart may reuse the same socket path; the kernel leaves the bound
    # pathname behind after the previous process is killed or stopped.
    try:
        args.socket.unlink()
    except FileNotFoundError:
        pass

    with socketserver.ThreadingUnixStreamServer(str(args.socket), Session) as server:
        server.daemon_threads = True
        server.normalizer = Normalizer(args.worker)
        server.store = None
        server.vault = None
        if args.store is not None:
            server.store = Store(args.store, args.crash_at, normalizer=server.normalizer)
            # Lets the hot-update path refuse calibration applications while a
            # revocable ticket is open or winding down.
            server.normalizer.store = server.store
        if server.store is not None or vault_dirs is not None:
            server.vault = Vault(vault_dirs, store=server.store)
            if server.store is not None and vault_dirs is not None:
                # Lets the archive ack path demand a fully protected window
                # before it releases the originals and their quota.
                server.store.vault = server.vault

        # serve_forever runs on a helper thread; the main thread waits for a
        # stop signal so Normalizer.close executes on the main thread and can
        # terminate even a candidate still blocked in its readiness handshake.
        stop = threading.Event()
        signal.signal(signal.SIGTERM, lambda signum, frame: stop.set())
        signal.signal(signal.SIGINT, lambda signum, frame: stop.set())
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        try:
            print('ready', flush=True)
            server_thread.start()
            stop.wait()
        finally:
            server.shutdown()
            server.server_close()
            server.normalizer.close()
            try:
                args.socket.unlink()
            except OSError:
                pass


if __name__ == '__main__':
    main()
