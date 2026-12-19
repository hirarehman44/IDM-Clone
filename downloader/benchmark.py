"""Performance comparison: 1 connection vs 4 parallel connections.

Downloads the same URL twice (first with 1 chunk, then with 4 chunks) using
the very same engine, measures the time of the *download phase* and reports
the speed-up.  Runs in its own thread so the GUI stays responsive.
"""

import os
import shutil
import tempfile
import threading
from dataclasses import dataclass

from .manager import DownloadTask
from .models import TaskState
from .utils import human_size, human_speed


@dataclass
class BenchResult:
    threads: int
    seconds: float
    size: int

    @property
    def speed(self):
        return self.size / self.seconds if self.seconds > 0 else 0.0


class Benchmark:
    def __init__(self, url, log_callback=None):
        self.url = url
        self._log_cb = log_callback
        self.current = None            # the DownloadTask currently running (for the GUI bars)
        self.results = []
        self.error = None
        self.report = ""
        self.finished = threading.Event()
        self._cancelled = False
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._run, name="benchmark", daemon=True)
        self._thread.start()

    def cancel(self):
        self._cancelled = True
        task = self.current
        if task is not None:
            task.cancel()

    def _log(self, message):
        if self._log_cb:
            self._log_cb(f"[benchmark] {message}")

    def _run(self):
        work_dir = tempfile.mkdtemp(prefix="pdc_benchmark_")
        try:
            for threads in (1, 4):
                if self._cancelled:
                    break
                self._log(f"Run with {threads} thread(s)...")
                task = DownloadTask(self.url, work_dir, num_chunks=threads, log_callback=self._log_cb)
                self.current = task
                task.start()
                task.wait()
                if self._cancelled:
                    break
                if task.state != TaskState.COMPLETED:
                    self.error = task.error_message or "download failed"
                    break
                if threads > 1 and len(task.chunks) < threads:
                    self.error = ("The server does not support Range requests (or the file is too small), "
                                  "so a parallel download is not possible - nothing to compare.")
                    break
                result = BenchResult(threads, task.download_seconds, task.info.size or task.snapshot().downloaded)
                self.results.append(result)
                self._log(f"{threads} thread(s): {result.seconds:.2f}s at {human_speed(result.speed)}")
                try:
                    os.remove(task.dest_path)
                except OSError:
                    pass
            self.report = self._build_report()
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)
            self.current = None
            self.finished.set()

    def _build_report(self):
        if self._cancelled:
            return "Benchmark cancelled."
        if self.error:
            return f"Benchmark failed: {self.error}"
        one, four = self.results
        speedup = one.seconds / four.seconds if four.seconds > 0 else float("inf")
        return (
            f"File size: {human_size(one.size)}\n\n"
            f"1 thread : {one.seconds:6.2f} s   ({human_speed(one.speed)})\n"
            f"4 threads: {four.seconds:6.2f} s   ({human_speed(four.speed)})\n\n"
            f"Speed-up : {speedup:.2f}x\n\n"
            "Note: the 4-thread run is only faster when the bottleneck is the\n"
            "per-connection speed (server/CDN limit, latency). If your link is\n"
            "already saturated by one connection the gain is small. The second\n"
            "run may also benefit from caching on the server side."
        )
