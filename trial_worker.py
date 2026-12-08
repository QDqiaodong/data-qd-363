"""Controllable calibration worker used by the reservation/trial tests.

Behavior is driven by files in the directory named by TRIAL_CONTROL_DIR:

* ``go``          worker waits for this file before sending ``ready``
* ``exit1``       worker exits (EOF) instead of answering its first reading
* ``exit2``       worker exits (EOF) instead of answering its second reading
* ``truncated2``  second reading gets a reply line without a trailing newline
* ``bad2``        second reading gets a reply whose value cannot validate

Every answered reading is appended to ``computed.log`` as ``revision raw\\n``.
"""
import os
from pathlib import Path
import socket
import sys
import time

from normalizer import put, take

CONTROL = Path(os.environ.get('TRIAL_CONTROL_DIR', '/tmp'))


def wait_go():
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if (CONTROL / 'go').exists():
            return
        time.sleep(0.01)
    raise RuntimeError('go file never appeared')


def log_computed(revision, raw):
    with (CONTROL / 'computed.log').open('a') as handle:
        handle.write(f'{revision} {raw}\n')


def run(argv):
    fd, revision, gain, bias = map(int, argv)
    # The baseline revision-1 worker must be ready immediately; only candidates wait.
    if revision > 1:
        wait_go()
    with socket.socket(fileno=fd) as endpoint, endpoint.makefile('rwb') as stream:
        if gain <= 0:
            put(stream, {'error': 'gain must be positive'})
            return
        put(stream, {'ready': revision})
        count = 0
        while True:
            try:
                raw = take(stream)['raw']
            except EOFError:
                return
            count += 1
            log_computed(revision, raw)
            # Fault injection only targets candidate workers (revision > 1);
            # the baseline revision-1 worker must keep serving every reading.
            if revision > 1 and count == 1 and (CONTROL / 'exit1').exists():
                return
            if revision > 1 and count == 2 and (CONTROL / 'exit2').exists():
                return
            if revision > 1 and count == 2 and (CONTROL / 'truncated2').exists():
                stream.write(b'{"corrected":')
                stream.flush()
                return
            if revision > 1 and count == 2 and (CONTROL / 'bad2').exists():
                put(stream, {'corrected': None})
                continue
            put(stream, {'corrected': raw * gain + bias})


if __name__ == '__main__':
    run(sys.argv[1:])
