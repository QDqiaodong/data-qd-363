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

Revocable captures (tickets): the store adds three commands whose request objects contain exactly their listed fields. `{"capture_start":[N,V]}` asks for the next revocable capture; sequence, raw range, quota and conflicts are the same as `capture`, and whenever the original rule would directly answer with an existing receipt or error, that exact result is returned instead. On acceptance the service replies `{"started":T}`, where `T` is a positive ticket number that is never reused for the life of the process. The ticket snapshots the calibration active at acceptance and the configured `--worker` entry computes the result on a private worker process, so a worker parked on a half reply never blocks the active worker used by ordinary `raw`, registered batches or a later same-sequence `capture`. `{"capture_result":T}` replies `{"pending":true}` while the computation is open, the original durable capture receipt on success, or `{"error":"worker unavailable"}` when the calculation fails; the query may come from another session after the initiating session disconnects.

`{"capture_cancel":T}` and the ticket's durable commit are mutually exclusive: exactly one wins the race. A winning cancellation replies `{"cancelled":T}`, resending the same cancel returns that same result, and `capture_result` then answers `{"error":"capture cancelled"}`. The reading is never appended or persisted, and the late worker answer is consumed by the ticket's own worker stream and discarded, so it can never become another request's result. If the ticket already committed or its computation failed, cancel replies `{"error":"capture finished"}` while the committed receipt stays queryable. Only the most recently accepted ticket is retained: once a newer ticket is accepted, `capture_result`/`capture_cancel` for any older id reply `{"error":"unknown capture"}`; unknown ids and ids from before a restart get the same answer. Tickets are process-local; after a restart the durable receipts are reconciled through the original `capture` retry. Malformed ticket shapes or ids reply `invalid store request`.

Only one unresolved ticket is accepted at a time. A new `capture_start` may reply `capture busy` while the previous cancellation's worker call is still winding down, while a verified trial is in progress or a previous-generation worker is still draining, or while a plain `capture` holds the sequence. During a revocable capture and its cleanup, a well-formed calibration revision application may likewise receive `capture busy`; `raw`, `status`, reservations and the archive keep their semantics, and registered batches keep using their originally pinned worker. These gates, together with the trial and retirement rules, keep at most two calibration worker processes alive at once.

Archive: `{"archive_open":true}` freezes the window from the earliest unarchived sequence to the current durable tail and answers `{"from":F,"through":T}`; an empty store answers `{"empty":true}`. Reopening while a window is unacknowledged returns the same window, and restarts or new captures never widen it. `{"archive_page":[F,T,A,L]}` returns at most `L` (`1..32`) ascending receipts with sequence after `A` as `{"rows":[…]}`, where `F-1 <= A <= T`; pages already inside the window may be re-read, and an `A` beyond the persisted delivered prefix gives `page gap`. Delivery progress is persisted before each page reply. `{"archive_ack":[F,T]}` is accepted only for the current open window once it has been delivered through `T`; early ack gives `archive incomplete`. After the ack commit the service replies `{"archived_through":T}`, releases the whole window's quota and purges its receipts. Only the most recently archived window may be acked again (the original result is returned and the current newer window is untouched); any other mismatched page or ack tuple is `unknown window`, and pages/acks of older windows are invalid once a newer window is confirmed.

`--crash-at SPEC` (repeatable) SIGKILLs the front end at an injected point: `capture:N:before` after the worker result and before the reading commit, `capture:N:after` after the capture commit and before its reply, and `ack:T:after` after the archive ack commit and before its reply.

`test_store.py` drives the store over real subprocesses, including the crash/restart handoff, the 512-record boundary, page gaps and coexistence with verified trials and reserved batches. A separate black-box acceptance driver lives outside the repository at `/workspace/acceptance/run_acceptance.py` (with `run_edge.py` for the protocol edge matrix).

## Removable-medium vault (`--vault A B C`)

Paging a window out with `archive_page` does not by itself leave the receipts
on media the lab can carry away, and `archive_ack` deletes the originals. With
`--vault A B C` the front end erasure-codes each frozen window across three
trusted local directories (one per removable medium), so the bench can review
a transferred window with one medium absent and the archivist releases capture
quota only once a single-disk loss cannot lose data:

```sh
python3 -B normalizer.py /tmp/vault.sock --store /tmp/store-dir --vault /mnt/a /mnt/b /mnt/c
python3 -B normalizer.py /tmp/review.sock --vault /mnt/a /mnt/b /mnt/c   # independent reviewer
```

The three directories must be distinct absolute paths; the service starts even
when they are absent, and media may be re-attached or swapped for blank disks
between operations (the same path reappearing does not mean the same data is
still there). Each group of three blank media serves one frozen window as
defined by `archive_open`. A medium holds a single `vault.dat` image rewritten
in place — never a full-size temp copy — so its logical footprint stays under
6 KiB (temp files included) at every request boundary and after a SIGKILL. The
window's records are packed 16 bytes each (raw i32, revision i32, corrected
i64, sequence implicit); the image is split into two halves and the media hold
half-1, half-2 and their XOR, so any two media rebuild the whole window. A
full 512-record window needs about 4.1 KiB per medium. Windows whose actual
`corrected` values (including custom `--worker` results) exceed the signed
64-bit medium range are refused with `{"error":"vault unsupported"}` and leave
media and source window untouched; the old capture value behavior is
unchanged.

`{"archive_vault":[F,T]}` transfers the current frozen window to the media.
With no matching source window the answer is `{"error":"unknown window"}`. Two
usable media already deliver the complete window (`{"vault":"degraded"}`); all
three present with every pair able to rebuild the window is
`{"vault":"protected"}`; other expectable medium I/O failures answer
`{"error":"vault unavailable"}`. Resending the same window, restarting after a
force-stop, or swapping in blank media all resume the transfer, and intact
data on a medium takes no extra share. A transfer is not a page delivery of
the original archive. A medium still bound to another window is never mixed
in: `{"error":"vault mismatch"}`.

`{"vault_page":[F,T,A,L]}` pages the window back with `archive_page`'s range,
page length, order and receipt format, from any legal cursor, served by the
source front end or an independent `--vault`-only front end alike — the review
relies only on the media at hand. Fewer than two media holding valid data for
the window, or a page the available pair cannot rebuild, answers
`{"error":"vault unavailable"}`; a window the media do not hold answers
`{"error":"unknown window"}`. Both new requests carry exactly their listed
fields; malformed shapes or values answer `{"error":"invalid vault request"}`.

On a vault-enabled source front end, `archive_ack` for the current window
still requires full page delivery (`archive incomplete`), and additionally
refuses with `{"error":"vault unprotected"}` whenever a medium is missing or
any pair of media cannot rebuild the exact window — the window and its quota
stay put, judged by the media content seen by that request. Once every pair
rebuilds it, the ack commits durably and releases quota as before; a repeated
ack of the most recently archived window still returns the original receipt.
Without `--vault` the archive behavior is unchanged.

`test_vault.py` drives the acceptance flow over real subprocesses: the
degraded two-medium transfer paged from an independent front end, the upgrade
to protected with a third blank medium, single-disk swaps, the ack crash
handoff that releases quota exactly once, and reading the whole window back
while losing one medium at a time.

## Trusted-instrument LQ01 volume audit (`audit_fifo`)

An operator session can collect one full offline volume from a trusted local
instrument over an exclusive FIFO. Send
`{"audit_fifo":"/path","profiles":[[gain,bias,tolerance],…],"run":K,"coverage":M}`
where `profiles` holds 1–8 triples (`gain` 1–32, `bias` −10000–10000,
`tolerance` 0–64,020,000), `K` is 2–32 and `M` is 1–524,288, all integers.
Malformed fields or a path that is not a readable FIFO return
`{"error":"invalid audit request"}`. Only one volume is ingested service-wide;
a second well-formed request while one is in progress returns
`{"error":"audit busy"}`. The blocking read runs on the session thread without
holding the service lock, so independent `status`/`raw` sessions still answer
within 400 ms while a device is paused.

The device opens the FIFO once, writes one ASCII-`LQ01` volume and closes its
write end: a `D` segment is the tag, a little-endian unsigned 16-bit sample
count (1–4096) and that many `int32 raw, int32 standard` pairs (raw within the
`raw` reading range, `|standard| <= 32,010,000`); a `G` segment is the tag plus
a positive unsigned 32-bit outage slot count; the `E` trailer is the tag, one
profile-index byte and an unsigned 32-bit total slot count, after which the
write end must close. Slots are 1-based (each sample one slot, each outage its
declared count), at least one pair is required and the valid total is at most
1,048,576 slots and must equal the trailer. Read boundaries may fall on any
byte. A writer that closes before the volume is complete yields
`{"error":"incomplete volume"}`; any structural/value violation, a trailer
mismatch or bytes after the trailer yields `{"error":"invalid volume"}`. Both
errors carry no quality verdict and leave the session ready for the next
volume.

A complete volume returns
`{"volume":{"profile":I,"pairs":P,"missing":G},"decision":D,"first_run":S}`.
The trailer-selected profile compares `raw*gain+bias` against the standard
channel; only an absolute error strictly greater than the profile tolerance is
out of tolerance. The first slot starting a run of `K` consecutive
out-of-tolerance samples is `S` with decision `hold`; ordinary data-segment
ends do not break a run, while outage slots and in-tolerance samples do. With
no such run `S` is `null`, and the decision is `release` only when at least `M`
negative and `M` non-negative raw samples were seen, otherwise `repeat`. The
audit never changes the active calibration, writes no data file and spawns no
process; the streaming parser keeps the RSS increment of a maximum-slot volume
under 12 MiB. `test_audit.py` drives the full acceptance matrix against the
real front end, using `audit_io.py` to build volumes and emulate FIFO devices.

The socket is for trusted local acquisition and operator clients. The front end serializes each worker's request stream and runs candidate trials on a dedicated thread so status and ordinary readings are never blocked. It reports unexpected worker loss as unavailable. Use a fresh socket path for each service run. Python 3.11 on POSIX, standard library only.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The synthetic demo deliberately holds a reading on the old worker, promotes a new PID, and checks that the same session receives 15 for the old reading and 27 for the new one. A worker with a zero gain is refused before activation. `test_trial.py` drives the verified-trial and reservation flow against a controllable worker (`trial_worker.py`) whose behavior is steered by files under `TRIAL_CONTROL_DIR`. `test_capture_tickets.py` drives the revocable ticket protocol and the half-reply withdrawal/replacement scenario against `ticket_pause_worker.py`, steered by `TICKET_CONTROL_DIR`.
