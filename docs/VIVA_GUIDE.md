# Viva Guide - PDC Download Manager

## 1. The 30-second summary
"We built an IDM-style download manager (Python GUI + C++ pthread engine). It asks the server for the file size and whether it supports HTTP Range requests.
If yes, it splits the file into 4 byte ranges, downloads them simultaneously with 4 threads (one TCP connection each),
writes each range to its own part file, then concatenates the parts in order and checks the final size and SHA-256.
Pause, resume and cancel are implemented with thread-synchronisation primitives. A benchmark compares 1 vs 4 threads."

## 2. PDC concepts mapped to the code
| Concept | In our project |
|---|---|
| **Parallelism / data decomposition** | One file -> 4 independent byte ranges (`plan_chunks`). Each range is an independent task. |
| **Concurrency / multithreading** | 4 **POSIX threads** (`pthread_create` in `native/idm_engine.cpp`, `worker_main`) + the engine's main thread, controlled by the Python controller thread and the GUI thread. |
| **I/O-bound work & the GIL** | The workers are C++ pthreads, so they never touch the Python GIL: 4 `recv()` calls run truly in parallel on separate OS threads. |
| **Sockets / HTTP** | `http.client` opens a TCP socket and sends `GET /file`, `Range: bytes=a-b`. Server replies `206 Partial Content` + `Content-Range`. |
| **Shared resources** | `_total` (bytes downloaded by all threads), `state`, speed samples. |
| **Synchronisation** | C++: `pthread_mutex_t` + `pthread_cond_t` = pause gate and interruptible retry sleep, `std::atomic` progress counters, per-chunk mutex around the socket fd, `pthread_join` = barrier. Python: `RLock` protects the shared byte counter and state. |
| **Avoiding contention** | Each worker has its **own part file** and its own `chunk.downloaded` (single writer) - only the global counter needs a lock. |
| **Producer/consumer** | The engine writes event lines to a pipe, the controller turns them into shared state and log lines in a `queue.Queue`; the GUI thread consumes them. Widgets are only touched by the GUI thread (Tkinter is not thread-safe). |
| **Fault tolerance** | Retry with exponential backoff, resume from the byte already saved (`Range: bytes=start+downloaded-end`). |
| **Speed-up / Amdahl** | Speed-up = T(1 thread) / T(4 threads). Not exactly 4x: probing, merging and bandwidth limits are serial parts. Benchmark button measures it. |
| **Race conditions / deadlock** | No nested locks held across blocking calls -> no deadlock. Lock is held only for tiny critical sections. |

## 3. Walk-through of a download (follow this in the code)
1. `DownloadTask.start()` -> controller thread `_controller()`.
2. `probe()` sends `GET` with `Range: bytes=0-0`. `206` + `Content-Range: bytes 0-0/TOTAL` => Range supported, size = TOTAL. `200` => not supported.
3. `plan_chunks(size, True, 4)`: `base = size // 4`; last chunk takes the remainder -> ranges never overlap, cover everything.
4. `_download_all()` starts `native/idm_engine`, which calls `pthread_create` 4 times and `pthread_join`s them; Python reads its events.
5. `fetch()` (C++): `GET Range: bytes=START-END`, check `206` and `Content-Range`, loop `recv(64 KB)` -> `fwrite` -> `downloaded += n`; Python sums the chunks into `_total` under its lock.
6. `_merge()`: for chunk 0..3 in order append part file to `name.merging`, verify each part length, verify total, `os.replace` to final name, delete parts.

## 4. Pause / Resume / Cancel
* **Pause**: Python sends `PAUSE`; the engine sets an atomic flag. Each pthread checks it every 64 KB; with Range support it **closes its socket** and waits.
* **Resume**: `RESUME` -> `pthread_cond_broadcast`; workers reconnect with `Range: bytes=(start + downloaded)-end`, so nothing is downloaded twice.
* **Cancel**: `CANCEL` -> stop flag, wake paused pthreads, `shutdown()` on every socket to break a blocked `recv()`; Python then deletes the part files.

## 5. Likely viva questions
**Q: Why split into exactly 4 chunks? Why not more?**  The lab requires 4; in practice more connections help until bandwidth or server limits are hit, and some servers throttle/ban many connections per IP. The constant is `DEFAULT_CHUNKS`.

**Q: How do you know the server supports Range?**  We request `bytes=0-0`; only `206 Partial Content` with a valid `Content-Range` counts. Some servers advertise `Accept-Ranges` but ignore it, so we trust behaviour, not the header. Workers re-check `206` and the start offset of every response.

**Q: What if the server does not support Range?**  One connection downloads the whole file (graceful fallback, logged in the GUI).

**Q: Why use a lock if each thread writes its own file?**  The per-chunk counters have a single writer, but the overall counter is written by all 4 threads. `_total += n` is read-modify-write, not atomic, so updates could be lost without the lock.

**Q: How do you prove the workers are pthreads?**  `tests/test_native_pthreads.py` reads `/proc/<engine pid>/task`: 1 main thread + 4 threads named `idm-worker-1..4`; the engine logs 4 successful `pthread_create` calls with 4 different thread ids, and Python has no `chunk-*` threads.

**Q: How do Python and C++ talk?**  The engine is a child process: commands `PAUSE/RESUME/CANCEL` on stdin, events (`READY`, `LOG`, `P idx bytes state`, `END`) on stdout.

**Q: Could threads corrupt the final file?**  No: separate part files, merged in index order by one thread after all workers finish, with length checks.

**Q: Why Accept-Encoding: identity?**  With gzip, Content-Length and byte offsets refer to compressed data and chunks could not be joined correctly.

**Q: Why is the GUI not freezing?**  All network/disk work is in other threads; the GUI thread only runs a 150 ms timer that reads `snapshot()`.

**Q: Why doesn't a worker update the progress bar directly?**  Tkinter is not thread-safe; only the main thread may touch widgets.

**Q: How is speed computed?**  Moving average of bytes over the last 3 seconds; ETA = remaining bytes / speed.

**Q: Why might 4 threads NOT be faster?**  If one connection already saturates your link, or the server limits total bandwidth per client (not per connection), or the file is tiny (connection setup dominates).

**Q: How is connection loss handled?**  Socket error -> chunk goes to *Retrying*, waits 0.5/1/2/4/8 s, reconnects at the saved offset; up to 5 consecutive failures without progress, then the whole download fails with a message and temp files are removed.

**Q: Two-member split?**  Member A: engine (`http_client`, `manager`, `benchmark`). Member B: GUI, tests, documentation. (Adjust to your real split - the integrated app covers both.)

## 6. Demo script (5 minutes)
1. `python -m tests.test_server --port 8000`, run the app.
2. (Build once: `make -C native`.) Download `http://127.0.0.1:8000/data/20000000?rate=500` - point at the 4 colour bars, the log's 4 different `GET Range` lines, speed ~2 MB/s (4 x 500 KB/s).
3. Pause -> numbers freeze, log says connections closed; Resume -> continues; show it finishes with SHA-256.
4. Cancel a second download -> show folder has no leftovers.
5. Press *Compare 1 vs 4 threads* -> ~4x speed-up.
6. Try `?norange=1`, `/status/404`, an invalid URL -> graceful messages.
7. `python -m unittest discover -v` -> 25 tests pass; `ls /proc/<pid>/task` during a download shows the 4 `idm-worker-N` pthreads.
