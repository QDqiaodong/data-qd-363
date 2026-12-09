"""Binary LQ01 volume builders and FIFO device emulation for audit tests."""
import os
import struct
import threading
import time


def audit_request(fifo, profiles, run, coverage):
    return {
        'audit_fifo': fifo,
        'profiles': [list(profile) for profile in profiles],
        'run': run,
        'coverage': coverage,
    }


def d_segment(pairs):
    payload = struct.pack('<H', len(pairs))
    for raw, standard in pairs:
        payload += struct.pack('<ii', raw, standard)
    return b'D' + payload


def g_segment(empty):
    return b'G' + struct.pack('<I', empty)


def trailer(profile_index, total_slots):
    return b'E' + struct.pack('<BI', profile_index, total_slots)


def volume(pairs_by_segment, gaps, profile_index, total_slots):
    """Build a full LQ01 volume.

    ``gaps`` is a list of ``(after_segment_index, empty)`` tuples giving the
    number of gap slots to declare between data segments.
    """
    data = b'LQ01'
    gap_map = dict(gaps)
    for index, pairs in enumerate(pairs_by_segment):
        data += d_segment(pairs)
        if index in gap_map:
            data += g_segment(gap_map[index])
    data += trailer(profile_index, total_slots)
    return data


def serve_fifo(path, chunks, delay=0.0):
    """Write ``chunks`` to a FIFO from a helper thread, then close the write end."""
    def _writer():
        fd = os.open(path, os.O_WRONLY)
        try:
            for chunk in chunks:
                if delay:
                    import time
                    time.sleep(delay)
                os.write(fd, chunk)
        finally:
            os.close(fd)

    thread = threading.Thread(target=_writer, daemon=True)
    thread.start()
    return thread


class FifoDevice:
    """A controllable device: opens the FIFO and exposes staged writes/close."""

    def __init__(self, path):
        self.path = path
        self.fd = None
        self.lock = threading.Lock()

    def open(self):
        self.fd = os.open(self.path, os.O_WRONLY)

    def open_nonblocking(self):
        """Open for writing without a reader, or raise if none is present."""
        self.fd = os.open(self.path, os.O_WRONLY | os.O_NONBLOCK)

    def write(self, data):
        with self.lock:
            os.write(self.fd, data)

    def hold(self, seconds):
        import time
        time.sleep(seconds)

    def close(self):
        with self.lock:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None


def offer_volume(path, payload, ready_timeout=2.0):
    """Write one complete volume if a reader opens the FIFO in time.

    Returns True when the volume was delivered, False when no reader ever
    connected (the request was rejected before touching this FIFO).
    """
    deadline = time.monotonic() + ready_timeout
    fd = None
    while time.monotonic() < deadline:
        try:
            fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
            break
        except OSError:
            time.sleep(0.01)
    if fd is None:
        return False
    try:
        # Switch to blocking so a full write never reports a short count.
        os.set_blocking(fd, True)
        os.write(fd, payload)
    finally:
        os.close(fd)
    return True
