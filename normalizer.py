"""Unix-socket front end for rolling replacement of acquisition workers."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import socket
import socketserver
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


class Rejected(ValueError):
    pass


class TrialFailed(Exception):
    pass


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


class Worker:
    def __init__(self, entry, revision, gain, bias, timeout=TIMEOUT, on_spawn=None):
        self.revision = revision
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
                if batch is None:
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
    args = parser.parse_args()
    with socketserver.ThreadingUnixStreamServer(str(args.socket), Session) as server:
        server.daemon_threads = True
        server.normalizer = Normalizer(args.worker)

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


if __name__ == '__main__':
    main()
