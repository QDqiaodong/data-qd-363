from normalizer import put, take
from scenario import client, exchange, service, wait_file

with service() as folder, client(folder) as session, client(folder) as operator:
    before = exchange(session, {'status': True})
    rejected = exchange(operator, {'revision': 2, 'gain': 0, 'bias': 0})
    assert 'candidate rejected' in rejected['error']
    assert exchange(session, {'status': True}) == before
    print(f"Rejected candidate; worker PID {before['worker_pid']} remains active")
    put(session, {'raw': 15})
    wait_file(folder / 'reading')
    replacement = exchange(operator, {'revision': 2, 'gain': 2, 'bias': -3})
    assert replacement['worker_pid'] != before['worker_pid']
    assert exchange(operator, {'raw': 15})['corrected'] == 27
    (folder / 'release').touch()
    old, new = take(session), exchange(session, {'raw': 15})
    assert old == {**before, 'corrected': 15} and new == {**replacement, 'corrected': 27}
    print(f"Same session, old in-flight reading {old['corrected']} from PID {old['worker_pid']}; "
          f"new reading {new['corrected']} from PID {new['worker_pid']}")
