# Live acquisition worker replacement

A lab acquisition front end normalizes integer readings through a separate worker process. Start `python3 -B normalizer.py /tmp/normalizer.sock` at an unused socket path. For each line-delimited JSON object, the service sends a line-delimited result. `{"raw":15}` returns the normalized integer, the active calibration revision and the worker PID. `{"status":true}` returns the active revision and PID. `{"revision":2,"gain":2,"bias":-3}` asks a candidate worker to start with a new calibration. A worker must acknowledge readiness before the front end activates it. At most one retired worker drains admitted calls. Acquired connections continue to use the front end across replacement. A rejected candidate leaves the old worker active.

## Verified calibration trials

A hot update may carry `checks`: an array of 1 to 8 `[raw, expected]` pairs. `raw` uses the original reading range; `expected` is an integer whose absolute value is at most 32,010,000. A malformed array is rejected with `{"error":"invalid checks"}`. With `checks`, the candidate first follows the original `ready` protocol, then computes each reference reading in order. Every complete reply must carry an integer `corrected` equal to `expected`. All checks must pass within three seconds of the trial starting; a child exit, truncated reply, framing/value error, or missed deadline yields `{"error":"candidate checks failed"}` and leaves the active revision untouched. The same revision number may be resubmitted after a failure. Only on full success is the original success receipt returned and the candidate published.

Only one trial runs at a time, including time spent waiting for `ready`. Other well-formed hot updates then receive `{"error":"trial in progress"}`, while an ordinary `status` still returns the current revision within 400 ms and ordinary readings keep going to the active worker. A hot update without `checks`, and draining of already accepted legacy readings, keep their original behavior; no more than two calibration workers are alive at once.

## Reserved acquisition batches

On a separate long-lived connection an acquisition client may send `{"reserve":N,"revision":R}`, with `1 <= N <= 16` and a legal revision `R`. Malformed requests get `{"error":"invalid reserve"}`; without a matching in-progress trial the answer is `{"error":"no trial"}`; once eight batches are outstanding service-wide the answer is `{"error":"reservations full"}`. On success the service immediately answers `{"reserved":N,"revision":R}`, after which the next `N` lines on that connection are ordinary `raw` requests, which may be pipelined. No further ordinary requests are accepted until the whole batch has replies. Rows registered before a trial concludes are never submitted to a worker while the verdict is pending; afterward answers come back in input order. On success the whole batch runs on the candidate worker, on rejection on the worker that was active at registration. A same-number retry or a later published revision never moves an unfinished batch off its chosen worker. A parseable but illegal reading still occupies one row and returns the original reading error.

If the sender disconnects or shuts its write direction while the trial is undecided, the whole batch is cancelled and its reservation slot frees within 400 ms, even if complete lines and half-lines were already sent. A cancelled batch never triggers a worker calculation; an active connection that already delivered data keeps its original reservation. After the verdict, processed readings finish under the original semantics, and the last row, disconnect, or session timeout releases the batch. While an old worker is still draining, additional hot updates keep the legacy rejection. Candidate reference receipts are used only by the trial itself.

The socket is for trusted local acquisition and operator clients. The front end serializes each worker's request stream and runs candidate trials on a dedicated thread so status and ordinary readings are never blocked. It reports unexpected worker loss as unavailable. Use a fresh socket path for each service run. Python 3.11 on POSIX, standard library only.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The synthetic demo deliberately holds a reading on the old worker, promotes a new PID, and checks that the same session receives 15 for the old reading and 27 for the new one. A worker with a zero gain is refused before activation. `test_trial.py` drives the verified-trial and reservation flow against a controllable worker (`trial_worker.py`) whose behavior is steered by files under `TRIAL_CONTROL_DIR`.
