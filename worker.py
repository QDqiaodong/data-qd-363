"""An independent integer calibration worker using an inherited descriptor."""
import socket
import sys

from normalizer import put, take


def run(argv, before=None):
    fd, revision, gain, bias = map(int, argv)
    with socket.socket(fileno=fd) as endpoint, endpoint.makefile('rwb') as stream:
        if gain <= 0:
            put(stream, {'error': 'gain must be positive'})
            return
        put(stream, {'ready': revision})
        while True:
            try:
                raw = take(stream)['raw']
            except EOFError:
                return
            if before is not None:
                before(revision, raw)
            put(stream, {'corrected': raw * gain + bias})


if __name__ == '__main__':
    run(sys.argv[1:])
