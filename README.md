# Live acquisition worker replacement

A lab acquisition front end normalizes integer readings through a separate worker process. Start `python3 -B normalizer.py /tmp/normalizer.sock` at an unused socket path. For each line-delimited JSON object, the service sends a line-delimited result. `{"raw":15}` returns the normalized integer, the active calibration revision and the worker PID. `{"status":true}` returns the active revision and PID. `{"revision":2,"gain":2,"bias":-3}` asks a candidate worker to start with a new calibration. A worker must acknowledge readiness before the front end activates it. At most one retired worker drains admitted calls. Acquired connections continue to use the front end across replacement. A rejected candidate leaves the old worker active.

The socket is for trusted local acquisition and operator clients. This baseline uses one synchronous request stream per worker and serializes candidate startup. It reports unexpected worker loss as unavailable. Use a fresh socket path for each service run. Python 3.11 on POSIX, standard library only.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The synthetic demo deliberately holds a reading on the old worker, promotes a new PID, and checks that the same session receives 15 for the old reading and 27 for the new one. A candidate with a zero gain is refused before activation.
