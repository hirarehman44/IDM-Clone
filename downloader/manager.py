"""The download task: probing, planning, progress bookkeeping and merging.

Life of a download
------------------
1. ``DownloadTask.start()`` launches a *controller* thread.
2. Controller: probe the server (size, Range support) -> split the file into
   4 byte ranges -> start the C++ engine (``native/idm_engine``).
3. The C++ engine creates 4 POSIX threads (``pthread_create``).  Each pthread
   owns ONE chunk: it sends ``GET`` with ``Range: bytes=START-END`` and streams
   the body into its own part file.  The controller only reads the engine's
   progress events (``downloader/native_engine.py``).
4. When the engine reports ``END ok`` the controller concatenates part0..part3
   in order into the final file and verifies the size.

Synchronisation
---------------
* Python side: ``_lock`` (RLock) protects the shared byte counter, state and
  speed samples (GUI thread and controller thread both touch them).
* C++ side (idm_engine.cpp): pthread mutex + condition variable (pause gate),
  atomics (progress), one mutex per chunk socket, ``pthread_join`` (barrier).
"""

import hashlib
import os
import shutil
import threading
import time
import traceback
from collections import deque

from .errors import DiskError, DownloadError
from .http_client import probe
from .native_engine import NativeEngine, NativeEngineError
from .models import Chunk, ChunkSnapshot, ChunkState, Snapshot, TaskState
from .utils import human_size, unique_path

DEFAULT_CHUNKS = 4
MAX_RETRIES = 5             # consecutive failures before a chunk gives up
SOCKET_TIMEOUT = 15         # seconds without data -> timeout -> retry (also used by the C++ engine)
SPEED_WINDOW = 3.0          # seconds used for the moving-average speed


class _Cancelled(Exception):
    """Internal: the user cancelled the task."""


def plan_chunks(size, supports_range, num_chunks):
    """Return a list of (start, end) inclusive byte ranges.

    * size known + Range supported + size >= num_chunks -> exactly ``num_chunks`` ranges
    * otherwise a single range (graceful fallback)
    The last chunk absorbs the remainder, so ranges never overlap and always
    cover the whole file: e.g. 10 bytes / 4 -> (0-1) (2-3) (4-5) (6-9).
    """
    if size is None:
        return [(0, None)]
    if not supports_range or size < num_chunks or num_chunks <= 1:
        return [(0, size - 1)]
    base = size // num_chunks
    ranges = []
    for i in range(num_chunks):
        start = i * base
        end = size - 1 if i == num_chunks - 1 else (i + 1) * base - 1
        ranges.append((start, end))
    return ranges


class DownloadTask:
    def __init__(self, url, save_dir, num_chunks=DEFAULT_CHUNKS, log_callback=None):
        self.url = url
        self.save_dir = save_dir
        self.num_chunks = num_chunks
        self._log_cb = log_callback

        self.info = None
        self.chunks = []
        self.dest_path = ""
        self.parts_dir = ""
        self.error_message = None
        self.sha256 = None
        self.download_seconds = 0.0     # time spent in the parallel phase

        self.state = TaskState.IDLE
        self._lock = threading.RLock()
        self._engine = None             # NativeEngine (C++ pthread workers) while downloading
        self.engine_pid = None          # pid of the C++ engine process (for tests / logs)
        self._total = 0                 # SHARED counter: bytes downloaded by all threads
        self._samples = deque()         # (time, total) pairs for speed
        self._elapsed_acc = 0.0
        self._seg_start = None
        self._thread = None
        self._cancel_requested = False

    # ------------------------------------------------------------------ API
    def start(self):
        if self._thread is not None:
            return
        self._set_state(TaskState.PROBING)
        self._thread = threading.Thread(target=self._controller, name="controller", daemon=True)
        self._thread.start()

    def pause(self):
        with self._lock:
            if self.state != TaskState.DOWNLOADING:
                return False
            self._close_elapsed_segment()
            self.state = TaskState.PAUSED
            engine = self._engine
        if engine:
            engine.send("PAUSE")
        self.log("Paused by user - workers are holding their position")
        return True

    def resume(self):
        with self._lock:
            if self.state != TaskState.PAUSED:
                return False
            self._samples.clear()
            self._seg_start = time.monotonic()
            self.state = TaskState.DOWNLOADING
            engine = self._engine
        if engine:
            engine.send("RESUME")
        self.log("Resumed - workers continue from their saved byte offsets")
        return True

    def cancel(self):
        with self._lock:
            if self.state in TaskState.TERMINAL or self._cancel_requested:
                return False
            self._cancel_requested = True
            self.state = TaskState.CANCELLING
            engine = self._engine
        self.log("Cancel requested")
        if engine:
            engine.send("CANCEL")  # C++ side wakes paused pthreads and shutdown()s their sockets
        return True

    def wait(self, timeout=None):
        """Block until the task reaches a final state.  Returns True if finished."""
        if self._thread is None:
            return True
        self._thread.join(timeout)
        return not self._thread.is_alive()

    @property
    def is_active(self):
        return self._thread is not None and self._thread.is_alive()

    @property
    def elapsed(self):
        with self._lock:
            extra = time.monotonic() - self._seg_start if self._seg_start else 0.0
            return self._elapsed_acc + extra

    def snapshot(self):
        """Thread-safe copy of the current progress (called by the GUI timer)."""
        now = time.monotonic()
        with self._lock:
            total = self._total
            size = self.info.size if self.info else None

            # moving-average speed over the last SPEED_WINDOW seconds
            speed = 0.0
            if self.state == TaskState.DOWNLOADING:
                self._samples.append((now, total))
                while len(self._samples) > 2 and now - self._samples[0][0] > SPEED_WINDOW:
                    self._samples.popleft()
                t0, b0 = self._samples[0]
                if now - t0 >= 0.25:
                    speed = max(0.0, (total - b0) / (now - t0))
            eta = None
            if size and speed > 0:
                eta = max(0.0, (size - total) / speed)

            percent = 0.0
            if size:
                percent = min(100.0, total * 100.0 / size)
            if self.state == TaskState.COMPLETED:
                percent = 100.0

            chunks = [
                ChunkSnapshot(c.index, c.start, c.end, c.downloaded, c.length, c.state)
                for c in self.chunks
            ]
            elapsed = self._elapsed_acc + (now - self._seg_start if self._seg_start else 0.0)
            return Snapshot(
                state=self.state,
                filename=self.info.filename if self.info else "",
                dest_path=self.dest_path,
                size=size,
                supports_range=self.info.supports_range if self.info else None,
                downloaded=total,
                percent=percent,
                speed=speed,
                eta=eta,
                elapsed=elapsed,
                error=self.error_message,
                chunks=chunks,
            )

    # -------------------------------------------------------------- helpers
    def log(self, message):
        if self._log_cb:
            stamp = time.strftime("%H:%M:%S")
            self._log_cb(f"[{stamp}] [{threading.current_thread().name}] {message}")

    def _set_state(self, state):
        with self._lock:
            self.state = state

    def _close_elapsed_segment(self):
        if self._seg_start is not None:
            self._elapsed_acc += time.monotonic() - self._seg_start
            self._seg_start = None

    # ----------------------------------------------------------- controller
    def _controller(self):
        try:
            self._probe_and_plan()
            if self.info.size == 0:
                self._create_empty_file()
            else:
                self._download_all()
                if self._cancel_requested:
                    raise _Cancelled()
                if self.error_message:
                    raise DownloadError(self.error_message)
                self._merge()
            with self._lock:
                self._close_elapsed_segment()
                self.state = TaskState.COMPLETED
            self.log(f"Download complete: {self.dest_path}")
        except _Cancelled:
            self._cleanup()
            with self._lock:
                self._close_elapsed_segment()
                self.state = TaskState.CANCELLED
            self.log("Download cancelled - temporary files removed")
        except DownloadError as exc:
            self._finish_failed(str(exc))
        except OSError as exc:
            self._finish_failed(f"Disk error: {exc}")
        except Exception as exc:  # never let a bug kill the thread silently
            self.log(traceback.format_exc())
            self._finish_failed(f"Unexpected error: {exc}")

    def _finish_failed(self, message):
        self._cleanup()
        with self._lock:
            self.error_message = message
            self._close_elapsed_segment()
            self.state = TaskState.FAILED
        self.log(f"FAILED: {message}")

    def _probe_and_plan(self):
        self.log(f"Contacting server: {self.url}")
        self.info = probe(self.url, SOCKET_TIMEOUT)
        info = self.info
        self.log(
            f"HTTP {info.status} | file: {info.filename} | size: {human_size(info.size)} | "
            f"Range support: {'YES (206 Partial Content)' if info.supports_range else 'NO'}"
        )
        if self._cancel_requested:
            raise _Cancelled()

        os.makedirs(self.save_dir, exist_ok=True)
        if not os.access(self.save_dir, os.W_OK):
            raise DiskError(f"The folder is not writable: {self.save_dir}")
        if info.size:
            free = shutil.disk_usage(self.save_dir).free
            needed = info.size * 2 + 1024 * 1024   # parts + merged file
            if free < needed:
                raise DiskError(
                    f"Not enough disk space: need about {human_size(needed)}, "
                    f"only {human_size(free)} free."
                )
        self.dest_path = unique_path(os.path.join(self.save_dir, info.filename))
        self.parts_dir = self.dest_path + ".parts"

        ranges = plan_chunks(info.size, info.supports_range, self.num_chunks)
        if not info.supports_range and self.num_chunks > 1:
            self.log("Server does not support Range requests -> falling back to ONE connection")
        elif len(ranges) < self.num_chunks and self.num_chunks > 1:
            self.log("File too small to split -> using ONE connection")

        if info.size != 0:   # size None (unknown) still needs a folder for the part file
            os.makedirs(self.parts_dir, exist_ok=True)
        chunks = []
        for i, (start, end) in enumerate(ranges):
            part = os.path.join(self.parts_dir, f"chunk{i}.part")
            chunks.append(Chunk(i, start, end, part))
            rng = f"bytes={start}-{'' if end is None else end}"
            self.log(f"Chunk {i + 1}/{len(ranges)} planned: {rng}")
        self.chunks = chunks

    def _create_empty_file(self):
        open(self.dest_path, "wb").close()
        self.log("Remote file is empty - created an empty file")

    def _download_all(self):
        with self._lock:
            if not self._cancel_requested:
                self.state = TaskState.DOWNLOADING
            self._seg_start = time.monotonic()
        t0 = time.monotonic()
        specs = [(c.index, c.start, c.end, c.part_path) for c in self.chunks]
        engine = NativeEngine(self.info.url, specs, self.info.supports_range,
                              timeout=SOCKET_TIMEOUT, retries=MAX_RETRIES)
        try:
            engine.start()
        except NativeEngineError as exc:
            raise DownloadError(str(exc))
        with self._lock:
            self._engine = engine
            self.engine_pid = engine.pid
            cancelled = self._cancel_requested
            paused = self.state == TaskState.PAUSED
        self.log(f"C++ pthread engine started (pid {engine.pid}) with {len(specs)} chunk(s)")
        if cancelled:                   # user clicked Cancel/Pause while the engine was starting
            engine.send("CANCEL")
        elif paused:
            engine.send("PAUSE")
        self._pump_engine(engine)
        self.download_seconds = time.monotonic() - t0

    _STATE_CODES = {
        "W": ChunkState.PENDING, "D": ChunkState.DOWNLOADING, "P": ChunkState.PAUSED,
        "R": ChunkState.RETRYING, "F": ChunkState.DONE, "E": ChunkState.ERROR,
        "S": ChunkState.STOPPED,
    }

    def _pump_engine(self, engine):
        """Read the C++ engine's events until it exits; mirror them into our shared state."""
        end_status, end_message, exit_code = None, "", None
        for event in engine.events():
            kind = event[0]
            if kind == "P":                              # progress of one chunk (one pthread)
                _, index, downloaded, code = event
                if 0 <= index < len(self.chunks):
                    chunk = self.chunks[index]
                    chunk.downloaded = downloaded
                    chunk.state = self._STATE_CODES.get(code, chunk.state)
                    with self._lock:                     # shared counter -> lock
                        self._total = sum(c.downloaded for c in self.chunks)
            elif kind == "LOG":
                _, index, text = event
                if self._log_cb:
                    name = f"chunk-{index + 1}" if index >= 0 else "engine"
                    self._log_cb(f"[{time.strftime('%H:%M:%S')}] [{name}] {text}")
            elif kind == "END":
                end_status, end_message = event[1], event[2]
            elif kind == "EOF":
                exit_code = event[1]
        with self._lock:
            self._engine = None
        if end_status == "error":
            self.error_message = end_message or "Download engine reported an error."
        elif end_status is None and not self._cancel_requested:
            self.error_message = f"The C++ download engine exited unexpectedly (code {exit_code})."

    # ---------------------------------------------------------------- merge
    def _merge(self):
        self._set_state(TaskState.MERGING)
        self.log("All chunks finished - reassembling in order")
        tmp_path = self.dest_path + ".merging"
        digest = hashlib.sha256()
        written = 0
        try:
            with open(tmp_path, "wb") as out:
                for chunk in sorted(self.chunks, key=lambda c: c.index):
                    actual = os.path.getsize(chunk.part_path)
                    if chunk.length is not None and actual != chunk.length:
                        raise DownloadError(
                            f"Chunk {chunk.index + 1} is corrupt ({actual} bytes, expected {chunk.length})."
                        )
                    with open(chunk.part_path, "rb") as part:
                        while True:
                            block = part.read(1024 * 1024)
                            if not block:
                                break
                            out.write(block)
                            digest.update(block)
                            written += len(block)
                    self.log(f"Appended chunk {chunk.index + 1} ({human_size(actual)})")
            if self.info.size is not None and written != self.info.size:
                raise DownloadError(
                    f"Final size mismatch: wrote {written} bytes, expected {self.info.size}."
                )
            os.replace(tmp_path, self.dest_path)
        except OSError as exc:
            raise DiskError(f"Could not assemble the final file: {exc}")
        finally:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
        self.sha256 = digest.hexdigest()
        shutil.rmtree(self.parts_dir, ignore_errors=True)
        self.log(f"Merged {human_size(written)} OK | SHA-256 {self.sha256[:16]}...")

    def _cleanup(self):
        if self.parts_dir:
            shutil.rmtree(self.parts_dir, ignore_errors=True)
        if self.dest_path:
            try:
                os.remove(self.dest_path + ".merging")
            except OSError:
                pass
