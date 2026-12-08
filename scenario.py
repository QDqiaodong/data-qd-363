"""Synthetic gauge readings and synchronization for real worker processes."""
import os
from contextlib import contextmanager
from pathlib import Path
import select
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from normalizer import put, take


def wait_file(path):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.01)
    raise TimeoutError(f'timed out waiting for {path.name}')


@contextmanager
def service(worker=None, env=None, control_dir=False):
    # A short path also fits the smaller Unix socket address limit on macOS.
    with TemporaryDirectory(prefix='norm-', dir='/tmp') as temp:
        folder = Path(temp)
        entry = Path(__file__).resolve().with_name('normalizer.py')
        command = [sys.executable, '-B', str(entry), str(folder / 'service.sock'),
                   '--worker', str(worker or Path(__file__).resolve())]
        child_env = dict(os.environ)
        if control_dir:
            child_env['TRIAL_CONTROL_DIR'] = str(folder)
        if env:
            child_env.update(env)
        with subprocess.Popen(command, cwd=folder, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, env=child_env) as process:
            try:
                if not select.select([process.stdout], [], [], 4)[0] or process.stdout.readline() != b'ready\n':
                    raise RuntimeError('front end did not become ready')
                (folder / 'service.pid').write_text(str(process.pid))
                yield folder
            finally:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)


@contextmanager
def client(folder):
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(5)
        conn.connect(str(folder / 'service.sock'))
        with conn.makefile('rwb') as stream:
            yield stream


def exchange(stream, message):
    put(stream, message)
    return take(stream)


def latch(revision, raw):
    if revision == 1 and raw == 15:
        Path('reading').touch()
        wait_file(Path('release'))


if __name__ == '__main__':
    from worker import run
    run(sys.argv[1:], before=latch)
