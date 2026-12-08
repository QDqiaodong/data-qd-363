"""Unix-socket front end for rolling replacement of acquisition workers."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import socket
import socketserver
import subprocess
import sys
from threading import Lock

LIMIT = 8192
TIMEOUT = 6


class Rejected(ValueError):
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
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise Rejected('invalid message JSON') from exc
    if type(value) is not dict:
        raise Rejected('expected an object')
    return value


class Worker:
    def __init__(self, entry, revision, gain, bias):
        self.revision = revision
        self.active = 0
        self.lock = Lock()
        parent, child = socket.socketpair()
        self.socket, self.process = parent, None
        self.stream = parent.makefile('rwb')
        parent.settimeout(TIMEOUT)
        try:
            with child:
                args = [sys.executable, '-B', str(entry), str(child.fileno()), str(revision), str(gain), str(bias)]
                self.process = subprocess.Popen(args, pass_fds=(child.fileno(),))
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
        self.stream.close()
        self.socket.close()
        if self.process is not None:
            try:
                self.process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=2)


class Normalizer:
    def __init__(self, worker_entry):
        self.entry = worker_entry
        self.lock = Lock()
        self.current = Worker(self.entry, 1, 1, 0)
        self.retired = None

    @contextmanager
    def loan(self):
        with self.lock:
            worker = self.current
            worker.active += 1
        try:
            yield worker
        finally:
            with self.lock:
                worker.active -= 1
                if self.retired is worker and not worker.active:
                    worker.close()
                    self.retired = None

    def dispatch(self, message):
        if message.keys() == {'raw'}:
            value = message['raw']
            if type(value) is not int or not -1_000_000 <= value <= 1_000_000:
                raise Rejected('raw measurement outside supported range')
            with self.loan() as worker:
                return worker.read(value)
        if message != {'status': True}:
            return self.replace(message)
        with self.lock:
            return {'revision': self.current.revision, 'worker_pid': self.current.process.pid}

    def replace(self, message):
        fields = ('revision', 'gain', 'bias')
        if message.keys() != set(fields) or any(type(message[key]) is not int for key in fields):
            raise Rejected('a replacement needs integer revision, gain and bias')
        revision, gain, bias = (message[field] for field in fields)
        if not 0 < revision <= (1 << 31) - 1 or not -32 <= gain <= 32 or not -10000 <= bias <= 10000:
            raise Rejected('calibration fields outside supported range')
        with self.lock:
            if revision <= self.current.revision:
                raise Rejected('calibration revision is stale')
            if self.retired is not None:
                raise Rejected('previous worker is still draining')
            candidate = Worker(self.entry, revision, gain, bias)
            old, self.current = self.current, candidate
            if old.active:
                self.retired = old
            else:
                old.close()
            return {'revision': revision, 'worker_pid': candidate.process.pid}

    def close(self):
        self.current.close()
        if self.retired is not None:
            self.retired.close()


class Session(socketserver.StreamRequestHandler):
    timeout = TIMEOUT * 2

    def handle(self):
        while True:
            try:
                message = take(self.rfile)
            except (EOFError, Rejected, OSError):
                return
            try:
                reply = self.server.normalizer.dispatch(message)
            except Rejected as exc:
                reply = {'error': str(exc)}
            except (EOFError, OSError) as exc:
                reply = {'error': f'worker unavailable: {type(exc).__name__}'}
            try:
                put(self.wfile, reply)
            except OSError:
                return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('socket', type=Path)
    parser.add_argument('--worker', type=Path, default=Path(__file__).with_name('worker.py'))
    args = parser.parse_args()
    with socketserver.ThreadingUnixStreamServer(str(args.socket), Session) as server:
        server.daemon_threads = True
        server.normalizer = Normalizer(args.worker)
        try:
            print('ready', flush=True)
            server.serve_forever()
        finally:
            server.normalizer.close()


if __name__ == '__main__':
    main()
