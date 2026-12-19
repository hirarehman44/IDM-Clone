"""Bridge between the Python application and the C++ pthread engine.

The engine (native/idm_engine.cpp) is started as a child process.  It creates
the download worker threads with ``pthread_create``.  Python only

  * starts the process        (``NativeEngine.start``)
  * sends commands over stdin (``PAUSE`` / ``RESUME`` / ``CANCEL``)
  * reads progress events from stdout (``NativeEngine.events``)

so no Python thread is involved in the actual downloading.

Event tuples produced by ``events()``:
  ("READY", pid, thread_count)         ("LOG", chunk_index, text)
  ("P", chunk_index, downloaded, code) ("END", "ok"|"cancelled"|"error", message)
  ("EOF", return_code)                 <- the process closed its stdout
"""

import os
import select
import subprocess
import threading
import time

ENGINE_FILENAME = "idm_engine"
CANCEL_KILL_AFTER = 8.0      # seconds: kill the process if it ignores CANCEL


class NativeEngineError(Exception):
    pass


def engine_path():
    """Path of the compiled engine (override with the IDM_ENGINE_PATH variable)."""
    override = os.environ.get("IDM_ENGINE_PATH")
    if override:
        return override
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(root, "native", ENGINE_FILENAME)


def engine_version(path=None):
    """Return the engine's version string (e.g. 'idm_engine 1.0 (POSIX threads / pthread) tls=no')."""
    path = path or engine_path()
    try:
        out = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=10)
    except OSError as exc:
        raise NativeEngineError(_missing_message(path, exc))
    return out.stdout.strip()


def _missing_message(path, exc):
    return (f"The native C++ download engine could not be started ({exc}).\n"
            f"Expected at: {path}\n"
            "Build it once with:   make -C native      (needs g++ and make: sudo apt install build-essential)")


class NativeEngine:
    def __init__(self, url, chunks, supports_range, timeout=15, retries=5, path=None):
        """``chunks`` = list of (index, start, end_or_None, part_file_path)."""
        self.url = url
        self.chunks = chunks
        self.supports_range = supports_range
        self.timeout = timeout
        self.retries = retries
        self.path = path or engine_path()
        self.proc = None
        self.pid = None
        self.returncode = None
        self._send_lock = threading.Lock()
        self._cancel_at = None

    def start(self):
        args = [self.path, "--url", self.url, "--range", "1" if self.supports_range else "0",
                "--timeout", str(self.timeout), "--retries", str(self.retries)]
        for index, start, end, part in self.chunks:
            args += ["--chunk", f"{index}:{start}:{-1 if end is None else end}:{part}"]
        try:
            self.proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                         stderr=subprocess.DEVNULL, bufsize=0)
        except OSError as exc:
            raise NativeEngineError(_missing_message(self.path, exc))
        self.pid = self.proc.pid

    def send(self, command):
        """Send PAUSE / RESUME / CANCEL to the engine."""
        if command == "CANCEL":
            self._cancel_at = time.monotonic()
        with self._send_lock:
            try:
                self.proc.stdin.write((command + "\n").encode())
                self.proc.stdin.flush()
            except (OSError, ValueError, AttributeError):
                pass            # engine already finished

    def kill(self):
        try:
            self.proc.kill()
        except OSError:
            pass

    def events(self):
        """Yield events until the engine exits (blocking generator)."""
        fd = self.proc.stdout.fileno()
        buffer = b""
        while True:
            ready, _, _ = select.select([fd], [], [], 0.5)
            if self._cancel_at and time.monotonic() - self._cancel_at > CANCEL_KILL_AFTER:
                self.kill()                      # watchdog: engine ignored CANCEL
                self._cancel_at = None
            if not ready:
                continue
            data = os.read(fd, 65536)
            if not data:
                break
            buffer += data
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                event = self._parse(line.decode("utf-8", "replace").strip())
                if event:
                    yield event
        self.returncode = self.proc.wait()
        for pipe in (self.proc.stdin, self.proc.stdout):
            try:
                pipe.close()
            except OSError:
                pass
        yield ("EOF", self.returncode)

    @staticmethod
    def _parse(line):
        parts = line.split(" ", 3)
        try:
            if parts[0] == "P" and len(parts) == 4:
                return ("P", int(parts[1]), int(parts[2]), parts[3])
            if parts[0] == "LOG" and len(parts) >= 3:
                return ("LOG", int(parts[1]), line.split(" ", 2)[2])
            if parts[0] == "READY" and len(parts) >= 3:
                return ("READY", int(parts[1]), int(parts[2]))
            if parts[0] == "END":
                return ("END", parts[1] if len(parts) > 1 else "", line.split(" ", 2)[2] if len(parts) > 2 else "")
        except ValueError:
            pass
        return None
