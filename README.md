# Live acquisition worker replacement

A lab acquisition front end normalizes integer readings through a separate worker process. Start `python3 -B normalizer.py /tmp/normalizer.sock` at an unused socket path. For each line-delimited JSON object, the service sends a line-delimited result. `{"raw":15}` returns the normalized integer, the active calibration revision and the worker PID. `{"status":true}` returns the active revision and PID. `{"revision":2,"gain":2,"bias":-3}` asks a candidate worker to start with a new calibration. A worker must acknowledge readiness before the front end activates it. At most one retired worker drains admitted calls. Acquired connections continue to use the front end across replacement. A rejected candidate leaves the old worker active.

## Verified calibration trials

A hot update may carry `checks`: an array of 1 to 8 `[raw, expected]` pairs. `raw` uses the original reading range; `expected` is an integer whose absolute value is at most 32,010,000. A malformed array is rejected with `{"error":"invalid checks"}`. With `checks`, the candidate first follows the original `ready` protocol, then computes each reference reading in order. Every complete reply must carry an integer `corrected` equal to `expected`. All checks must pass within three seconds of the trial starting; a child exit, truncated reply, framing/value error, or missed deadline yields `{"error":"candidate checks failed"}` and leaves the active revision untouched. The same revision number may be resubmitted after a failure. Only on full success is the original success receipt returned and the candidate published.

Only one trial runs at a time, including time spent waiting for `ready`. Other well-formed hot updates then receive `{"error":"trial in progress"}`, while an ordinary `status` still returns the current revision within 400 ms and ordinary readings keep going to the active worker. A hot update without `checks`, and draining of already accepted legacy readings, keep their original behavior; no more than two calibration workers are alive at once.

## Reserved acquisition batches

On a separate long-lived connection an acquisition client may send `{"reserve":N,"revision":R}`, with `1 <= N <= 16` and a legal revision `R`. Malformed requests get `{"error":"invalid reserve"}`; without a matching in-progress trial the answer is `{"error":"no trial"}`; once eight batches are outstanding service-wide the answer is `{"error":"reservations full"}`. On success the service immediately answers `{"reserved":N,"revision":R}`, after which the next `N` lines on that connection are ordinary `raw` requests, which may be pipelined. No further ordinary requests are accepted until the whole batch has replies. Rows registered before a trial concludes are never submitted to a worker while the verdict is pending; afterward answers come back in input order. On success the whole batch runs on the candidate worker, on rejection on the worker that was active at registration. A same-number retry or a later published revision never moves an unfinished batch off its chosen worker. A parseable but illegal reading still occupies one row and returns the original reading error.

If the sender disconnects or shuts its write direction while the trial is undecided, the whole batch is cancelled and its reservation slot frees within 400 ms, even if complete lines and half-lines were already sent. A cancelled batch never triggers a worker calculation; an active connection that already delivered data keeps its original reservation. After the verdict, processed readings finish under the original semantics, and the last row, disconnect, or session timeout releases the batch. While an old worker is still draining, additional hot updates keep the legacy rejection. Candidate reference receipts are used only by the trial itself.

## Durable capture store (`--store DIR`)

Run the same front end with a persistent directory to hand acquisition and archive sessions across front-end restarts:

```sh
python3 -B normalizer.py /tmp/store.sock --store /tmp/store-dir
python3 -B normalizer.py /tmp/store.sock --store /tmp/store-dir --crash-at capture:3:before
```

The original `raw`, `status`, verified/legacy hot updates and reserved batches keep their semantics on the same socket; the store adds three line commands. Every directory serves one front end, the worker always starts again at revision 1 after a restart, and all store state lives in one atomically replaced, fsynced `store.json` (the transient `store.json.tmp` is renamed away on every commit). At the 512-record ceiling the whole directory is about 30 KiB even with maximum-width integers, so the on-disk logical total stays below 96 KiB at quiescence and after a SIGKILL.

Capture: `{"capture":N,"raw":V}` with `1 <= N <= 2^31-1` and the original raw range `-1_000_000..1_000_000`. The success reply is the actual worker receipt `{"seq":N,"raw":V,"revision":R,"corrected":C}`, persisted before the reply is sent. A same-`N`/same-`V` retry of a still-unarchived receipt returns that exact receipt without recomputing; same `N` with a different `V` is `sequence conflict`; an already archived legal sequence is `already archived`; a skipped number is `sequence gap`. At most 512 unarchived receipts are kept: the next sequence at capacity gets `store full` (retries and gap checks still apply). While the next sequence is computing or committing, other requests for it get `capture busy`. A worker failure replies `worker unavailable` and leaves the sequence reusable. Malformed store commands or fields reply `invalid store request`; every error is `{"error":"…"}`.

Archive: `{"archive_open":true}` freezes the window from the earliest unarchived sequence to the current durable tail and answers `{"from":F,"through":T}`; an empty store answers `{"empty":true}`. Reopening while a window is unacknowledged returns the same window, and restarts or new captures never widen it. `{"archive_page":[F,T,A,L]}` returns at most `L` (`1..32`) ascending receipts with sequence after `A` as `{"rows":[…]}`, where `F-1 <= A <= T`; pages already inside the window may be re-read, and an `A` beyond the persisted delivered prefix gives `page gap`. Delivery progress is persisted before each page reply. `{"archive_ack":[F,T]}` is accepted only for the current open window once it has been delivered through `T`; early ack gives `archive incomplete`. After the ack commit the service replies `{"archived_through":T}`, releases the whole window's quota and purges its receipts. Only the most recently archived window may be acked again (the original result is returned and the current newer window is untouched); any other mismatched page or ack tuple is `unknown window`, and pages/acks of older windows are invalid once a newer window is confirmed.

`--crash-at SPEC` (repeatable) SIGKILLs the front end at an injected point: `capture:N:before` after the worker result and before the reading commit, `capture:N:after` after the capture commit and before its reply, and `ack:T:after` after the archive ack commit and before its reply.

`test_store.py` drives the store over real subprocesses, including the crash/restart handoff, the 512-record boundary, page gaps and coexistence with verified trials and reserved batches. A separate black-box acceptance driver lives outside the repository at `/workspace/acceptance/run_acceptance.py` (with `run_edge.py` for the protocol edge matrix).

The socket is for trusted local acquisition and operator clients. The front end serializes each worker's request stream and runs candidate trials on a dedicated thread so status and ordinary readings are never blocked. It reports unexpected worker loss as unavailable. Use a fresh socket path for each service run. Python 3.11 on POSIX, standard library only.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The synthetic demo deliberately holds a reading on the old worker, promotes a new PID, and checks that the same session receives 15 for the old reading and 27 for the new one. A worker with a zero gain is refused before activation. `test_trial.py` drives the verified-trial and reservation flow against a controllable worker (`trial_worker.py`) whose behavior is steered by files under `TRIAL_CONTROL_DIR`.
