# PDC Download Manager (IDM Clone)

A multi-threaded download manager for the **Parallel & Distributed Computing** lab.
Every file is split into **4 byte ranges** with HTTP `Range` headers and downloaded by
**4 concurrent threads**; the parts are then reassembled in order and verified.

Python 3.9+ (Tkinter GUI, probing, merging) + a **C++ engine using POSIX threads (`pthread`)** for the 4 download workers.
No pip packages; the engine needs `g++` and `make` (Linux / WSL).

## Features
| Requirement | Where |
|---|---|
| Dark IDM-style GUI, URL box, Download / Pause / Resume / Cancel | `gui/app.py`, `gui/theme.py` |
| Exactly 4 chunks via `Range: bytes=a-b` | `plan_chunks()` in `downloader/manager.py` |
| 4 concurrent threads (C++ `pthread_create`) | `native/idm_engine.cpp` (`worker_main`), started by `_download_all()` |
| 4 chunk bars + overall bar, live | `gui/app.py` (`_poll`, `_render`) |
| Server check, Range support check (probe) | `downloader/http_client.py` (`probe`) |
| Ordered reassembly + size check + SHA-256 | `_merge()` |
| Pause / Resume / Cancel | `pause()`, `resume()`, `cancel()` |
| Speed, downloaded, total, %, ETA, elapsed | `snapshot()` |
| Errors: bad URL, 404, refused, DNS, timeout, dropped connection, disk full, no-Range server | `errors.py`, retry logic in `worker_main()` (C++) |
| User-selected save folder | "Browse..." button |
| 1 thread vs 4 threads comparison | "Compare 1 vs 4 threads" button / `downloader/benchmark.py` |

## Project structure
```
idm_clone/
├── main.py                  # entry point
├── requirements.txt
├── README.md
├── docs/VIVA_GUIDE.md       # explanations + likely viva questions
├── native/
│   ├── idm_engine.cpp       # C++ pthread download workers (HTTP Range, retry, pause/resume/cancel)
│   └── Makefile
├── downloader/              # the engine (no GUI code)
│   ├── native_engine.py     # starts idm_engine, sends PAUSE/RESUME/CANCEL, reads progress
│   ├── errors.py            # exception types (+ "retriable" flag)
│   ├── http_client.py       # sockets/HTTP: probe, redirects, error mapping
│   ├── models.py            # Chunk, TaskState, Snapshot
│   ├── manager.py           # DownloadTask: threads, pause/resume/cancel, merge
│   ├── benchmark.py         # 1-thread vs 4-thread comparison
│   └── utils.py
├── gui/
│   ├── app.py               # Tkinter window
│   ├── theme.py             # dark theme
│   └── state_logic.py       # which buttons are enabled in which state
└── tests/
    ├── test_server.py       # local Range-capable HTTP server (for demos + tests)
    ├── test_downloader.py   # 19 automated tests (run through the C++ engine)
    └── test_native_pthreads.py  # 6 tests proving the workers are real pthreads
```

## Build the C++ pthread engine (once)
```
sudo apt install build-essential        # g++ and make (Ubuntu / Debian / WSL)
make -C native                          # creates native/idm_engine  (plain HTTP)
make -C native clean all TLS=1          # optional: also HTTPS (needs: sudo apt install libssl-dev)
native/idm_engine --version             # -> idm_engine 1.0 (POSIX threads / pthread) tls=no
```
The Python app finds `native/idm_engine` automatically (override with the `IDM_ENGINE_PATH` environment variable).
Python still does the HTTPS-capable probe; **https:// downloads need the `TLS=1` build** (otherwise a clear error is shown).

## Install and run in VS Code
1. Install **Python 3.9+** (python.org; on Windows tick *Add to PATH*) and **VS Code** with the *Python* extension.
2. **Windows / macOS:** Tkinter comes with Python. **Linux / WSL:** `sudo apt install python3-tk`
   (GUI windows on WSL need WSLg, i.e. Windows 11 or a recent Windows 10 build).
3. VS Code -> *File -> Open Folder...* -> select `idm_clone`.
4. Open the terminal (`` Ctrl+` ``) and run:
   ```
   python main.py          # Windows may need:  py main.py      Linux/macOS: python3 main.py
   ```
   (`requirements.txt` has no pip packages; build the engine first - see above; optionally create a venv: `python -m venv .venv`.)
5. Or press **F5** and choose *Run Download Manager* (`.vscode/launch.json` is included).

## Using it
1. Paste a URL, choose a folder (Browse...), press **Download**.
2. Watch the 4 coloured thread bars, the overall bar and the stats. The log shows each thread's `GET Range: bytes=...` request.
3. **Pause** closes the connections (Range servers) and freezes progress; **Resume** reconnects each thread at its saved offset; **Cancel** aborts and deletes temp files.
4. **Compare 1 vs 4 threads** downloads the file twice into a temp folder and shows the speed-up.

## Testing
### Automated (offline, ~7 s)
```
python -m unittest discover -v
```
25 tests (19 + 6 pthread tests): chunk maths, Range probing, byte-exact reassembly (SHA-256 on a size not divisible by 4),
proof of 4 simultaneous connections (server counts them), no-Range fallback, unknown size, empty/tiny files,
redirects, name collisions, pause/resume integrity, cancel cleanup, 404, connection refused, DNS failure,
dropped connections with retry, and 4-threads-faster-than-1.

### Manual test with the local test server (best for the demo)
Terminal 1: `python -m tests.test_server --port 8000`   Then paste into the app:

| URL | What it demonstrates |
|---|---|
| `http://127.0.0.1:8000/data/20000000?rate=500` | 20 MB, each connection limited to 500 KB/s -> 4 threads ~ 4x faster than 1 (use *Compare*) |
| `http://127.0.0.1:8000/data/5000000?rate=300` | slow download, perfect for Pause / Resume / Cancel |
| `http://127.0.0.1:8000/data/3000000?norange=1` | server without Range -> graceful single-connection fallback |
| `http://127.0.0.1:8000/data/3000000?flaky=1` | server cuts the first 4 connections -> retry/resume messages in the log |
| `http://127.0.0.1:8000/redirect?to=/data/1000000` | redirect handling |
| `http://127.0.0.1:8000/status/404` | HTTP error message |
| `ftp://x/y`, empty box, `http://127.0.0.1:1/x`, `http://no-such-host.invalid/a` | invalid URL, refused, DNS error dialogs |

### Real internet files (availability not guaranteed - public speed-test hosts change)
Examples: `http://ipv4.download.thinkbroadband.com/20MB.zip`, `https://lg-nyc.ramnode.com/100MB.test`,
Leaseweb speed-test hosts (`speedtest.fra1.de.leaseweb.net`, files like `10mb.bin`).
The log line `Range support: YES/NO` tells you whether the server allows parallel download.
Verify a download by comparing its SHA-256 (shown in the completion dialog) with
`certutil -hashfile file SHA256` (Windows) or `sha256sum file` (Linux).

## Architecture
```
GUI thread (Tkinter)                  Controller thread (Python)        C++ engine process: 4 pthreads
  Download -> DownloadTask.start() ──────►  1. probe(): GET Range: 0-0
  timer every 150 ms:                       2. plan_chunks(): 4 byte ranges
    task.snapshot()  ◄── shared state ────  3. start idm_engine ───────────►  chunk i: GET Range: a-b
    queue.get()      ◄── log queue ───────                                        write -> chunkI.part
  redraw bars/labels                        4. read engine events  ◄───────────  update shared counter (lock)
                                            5. merge parts 0..3 in order -> final file, verify size
```
* The 4 workers are **pthreads inside `idm_engine`** (`pthread_create` / `pthread_join`); Python only starts the process, sends
  `PAUSE`/`RESUME`/`CANCEL` on its stdin and reads `P <chunk> <bytes> <state>` lines from its stdout.
* Workers write to **separate part files** (no write conflicts); the Python side keeps the **shared byte counter under a lock**.
* The GUI never blocks: all network work is in threads; threads never touch widgets (they use a `queue.Queue`).
* Pause = flag + `pthread_cond_wait`; workers close their socket and wait; Resume = `pthread_cond_broadcast` and each worker reconnects with
  `Range: bytes=(start+already_downloaded)-end`. Cancel = stop flag + `shutdown()` on every socket to unblock `recv()`.

## Limitations (be honest in the viva)
* Servers without Range support are downloaded with 1 connection (parallelism is impossible) - pausing there keeps the socket open.
* No resume after closing the app (part files are deleted on exit/cancel) and no download queue/scheduler.
* The engine needs Linux/WSL (POSIX threads, `/proc`, `select` on pipes); native Windows Python is not supported by this version.
* The engine speaks HTTP/1.0 (so servers never use chunked encoding) and has no HTTPS unless built with `TLS=1`.
* HTTP/HTTPS only (no FTP), no authentication/cookies/proxy settings.
* Speed-up depends on the server: if one connection already fills your bandwidth, 4 threads will not be much faster.
