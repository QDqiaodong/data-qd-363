"""Controllable worker for the revocable-capture ticket tests.

Driven by files in the directory named by ``TICKET_CONTROL_DIR`` (default
``/tmp/ticket-control``).  It speaks the same inherited-descriptor protocol as
``worker.py`` and ``trial_worker.py``:

* ``go``              with ``TICKET_GATE_READY=1`` and revision > 1, wait for
                      this file before sending ``ready`` (used to park a verified
                      candidate while a batch is registered).
* ``exit_first``      one-shot: the first reading on this worker makes it exit
                      without a reply (used for the worker-unavailable path).
* ``pause_<raw>.half``
                      on a reading with that raw value, write the line prefix
                      ``{"corrected":`` without a newline, create
                      ``stalled_<raw>.marker``, then wait for
                      ``release_<raw>`` or the global ``release`` before
                      writing the rest of the JSON reply.
* ``pause_<raw>.wait``
                      create ``stalled_<raw>.marker`` and wait for a release
                      file before sending the full reply.

Every answered reading is appended to ``computed.log`` as
``pid revision raw corrected``.
"""
import os
from pathlib import Path
import socket
import sys
import time

from normalizer import put, take

CONTROL = Path(os.environ.get('TICKET_CONTROL_DIR', '/tmp/ticket-control'))


def wait_for(path, deadline_s=30):
    deadline = time.monotonic() + deadline_s
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.01)
    raise RuntimeError(f'timed out waiting for {path}')


def wait_for_release(raw, deadline_s=30):
    per_raw = CONTROL / f'release_{raw}'
    global_release = CONTROL / 'release'
    deadline = time.monotonic() + deadline_s
    while time.monotonic() < deadline:
        if per_raw.exists() or global_release.exists():
            return
        time.sleep(0.01)
    raise RuntimeError(f'timed out waiting for release for raw {raw}')


def log_computed(revision, raw, corrected):
    with (CONTROL / 'computed.log').open('a') as handle:
        handle.write(f'{os.getpid()} {revision} {raw} {corrected}\n')


def run(argv):
    fd, revision, gain, bias = map(int, argv)
    CONTROL.mkdir(parents=True, exist_ok=True)
    if os.environ.get('TICKET_GATE_READY') == '1' and revision > 1:
        wait_for(CONTROL / 'go')
    with socket.socket(fileno=fd) as endpoint, endpoint.makefile('rwb') as stream:
        if gain <= 0:
            put(stream, {'error': 'gain must be positive'})
            return
        put(stream, {'ready': revision})
        while True:
            try:
                message = take(stream)
            except EOFError:
                return
            raw = message['raw']
            if (CONTROL / 'exit_first').exists():
                # One-shot fault: this worker dies before answering.
                try:
                    (CONTROL / 'exit_first').unlink()
                except OSError:
                    pass
                return
            corrected = raw * gain + bias
            half = CONTROL / f'pause_{raw}.half'
            wait_pause = CONTROL / f'pause_{raw}.wait'
            if half.exists():
                stream.write(b'{"corrected":')
                stream.flush()
                (CONTROL / f'stalled_{raw}.marker').write_text(
                    f'{os.getpid()} {revision}\n')
                wait_for_release(raw)
                stream.write(f'{corrected}}}\n'.encode())
                stream.flush()
                log_computed(revision, raw, corrected)
                try:
                    half.unlink()
                except OSError:
                    pass
                continue
            if wait_pause.exists():
                (CONTROL / f'stalled_{raw}.marker').write_text(
                    f'{os.getpid()} {revision}\n')
                wait_for_release(raw)
                put(stream, {'corrected': corrected})
                log_computed(revision, raw, corrected)
                try:
                    wait_pause.unlink()
                except OSError:
                    pass
                continue
            put(stream, {'corrected': corrected})
            log_computed(revision, raw, corrected)


if __name__ == '__main__':
    run(sys.argv[1:])
