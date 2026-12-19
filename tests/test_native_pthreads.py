"""Proof that the four download workers are C++ POSIX threads (pthreads).

Build the engine first:   make -C native
Run:                      python -m unittest tests.test_native_pthreads -v

What is checked
* the engine binary really links/calls pthread_create (``nm -D``)
* while a download runs, the OS shows the engine process with 1 main thread +
  exactly 4 worker threads named idm-worker-1..4  (/proc/<pid>/task/*/comm)
* the engine logs 4 successful pthread_create() calls and 4 different thread ids
* Python itself starts NO worker threads (only the controller + GUI/main thread)
* pause closes the sockets, resume reconnects, cancel terminates the process
* a missing engine binary gives a clear error instead of a crash
"""

import hashlib
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import unittest

from downloader.manager import DownloadTask
from downloader.models import TaskState
from downloader.native_engine import NativeEngine, engine_path, engine_version
from tests.test_server import TestServer, synthetic_sha256


def proc_threads(pid):
    """{tid: thread_name} of a live process, read from /proc (Linux)."""
    result = {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        with open(f"/proc/{pid}/task/{tid}/comm") as fh:
            result[int(tid)] = fh.read().strip()
    return result


@unittest.skipUnless(os.path.isdir("/proc"), "needs Linux /proc (use Linux or WSL)")
class PthreadEngineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not os.path.exists(engine_path()):
            raise unittest.SkipTest("engine not built - run: make -C native")
        cls.server = TestServer(0)
        cls.server.start_in_thread()
        cls.base = cls.server.base_url

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="idm_pthread_")
        self.logs = []

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def wait_for(self, condition, timeout=10):
        end = time.time() + timeout
        while time.time() < end:
            if condition():
                return True
            time.sleep(0.05)
        return False

    # ------------------------------------------------------------------
    def test_engine_is_a_pthread_program(self):
        self.assertIn("pthread", engine_version().lower())
        if shutil.which("nm"):
            symbols = subprocess.run(["nm", "-D", engine_path()], capture_output=True, text=True).stdout
            self.assertIn("pthread_create", symbols)
            self.assertIn("pthread_join", symbols)
            self.assertIn("pthread_cond_wait", symbols)

    def test_four_download_workers_are_os_level_pthreads(self):
        task = DownloadTask(self.base + "/data/4000000?rate=400", self.tmp, log_callback=self.logs.append)
        task.start()
        self.assertTrue(self.wait_for(lambda: task.engine_pid and task.snapshot().downloaded > 100_000))
        pid = task.engine_pid

        # 1) the operating system sees 1 main thread + exactly 4 workers inside the C++ process
        self.assertTrue(self.wait_for(lambda: len(proc_threads(pid)) == 5), proc_threads(pid))
        names = sorted(proc_threads(pid).values())
        self.assertEqual(names, ["idm-worker-1", "idm-worker-2", "idm-worker-3", "idm-worker-4", "idm_engine"])

        # 2) Python did not create any download worker threads
        py_names = [t.name for t in threading.enumerate()]
        self.assertIn("controller", py_names)
        self.assertFalse([n for n in py_names if n.startswith(("chunk-", "idm-worker"))], py_names)

        # 3) the engine reports 4 successful pthread_create calls and 4 distinct thread ids
        self.assertTrue(self.wait_for(lambda: sum("pthread worker running" in l for l in self.logs) == 4))
        created = [l for l in self.logs if "pthread_create chunk" in l and "rc=0" in l]
        self.assertEqual(len(created), 4, created)
        tids = {re.search(r"tid=(\d+)", l).group(1) for l in self.logs if "pthread worker running" in l}
        self.assertEqual(len(tids), 4)
        self.assertEqual(tids, {str(t) for t, n in proc_threads(pid).items() if n.startswith("idm-worker")})

        # 4) the server sees 4 simultaneous connections (one per pthread)
        self.assertGreaterEqual(self.server.max_active, 4)

        task.cancel()
        self.assertTrue(task.wait(10))

    def test_single_connection_fallback_uses_one_pthread(self):
        task = DownloadTask(self.base + "/data/600000?norange=1&rate=300", self.tmp)
        task.start()
        self.assertTrue(self.wait_for(lambda: task.engine_pid and task.snapshot().downloaded > 10_000))
        self.assertTrue(self.wait_for(lambda: len(proc_threads(task.engine_pid)) == 2))
        task.cancel()
        self.assertTrue(task.wait(10))

    def test_pause_closes_sockets_resume_reconnects_cancel_kills_process(self):
        size = 3_000_000
        task = DownloadTask(self.base + f"/data/{size}?rate=600", self.tmp, log_callback=self.logs.append)
        task.start()
        self.assertTrue(self.wait_for(lambda: task.snapshot().downloaded > 150_000))
        self.assertTrue(task.pause())
        self.assertTrue(self.wait_for(lambda: self.server.active == 0, 5),
                        "pause should close every worker socket (Range server)")
        self.assertEqual(len(proc_threads(task.engine_pid)), 5, "pthreads stay alive while paused")
        self.assertTrue(self.wait_for(
            lambda: {c.state for c in task.snapshot().chunks} == {"Paused"}, 5),
            "all four chunks should report Paused")
        self.assertTrue(task.resume())
        self.assertTrue(task.wait(60))
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        with open(task.dest_path, "rb") as fh:
            self.assertEqual(hashlib.sha256(fh.read()).hexdigest(), synthetic_sha256(size))

        task2 = DownloadTask(self.base + "/data/5000000?rate=400", self.tmp)
        task2.start()
        self.assertTrue(self.wait_for(lambda: task2.engine_pid and task2.snapshot().downloaded > 50_000))
        pid = task2.engine_pid
        task2.cancel()
        self.assertTrue(task2.wait(10))
        self.assertEqual(task2.state, TaskState.CANCELLED)
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)                                   # process is gone

    def test_engine_works_standalone_with_four_chunks(self):
        size = 400_003
        base = size // 4
        specs, parts = [], []
        for i in range(4):
            start, end = i * base, size - 1 if i == 3 else (i + 1) * base - 1
            part = os.path.join(self.tmp, f"c{i}.part")
            parts.append(part)
            specs.append((i, start, end, part))
        engine = NativeEngine(self.base + f"/data/{size}", specs, True)
        engine.start()
        events = list(engine.events())
        ready = [e for e in events if e[0] == "READY"][0]
        self.assertEqual(ready[2], 4, "READY must report 4 worker pthreads")
        self.assertIn(("END", "ok", ""), events)
        joined = b""
        for part in parts:
            with open(part, "rb") as fh:
                joined += fh.read()
        self.assertEqual(hashlib.sha256(joined).hexdigest(), synthetic_sha256(size))

    def test_missing_engine_gives_clear_error(self):
        old = os.environ.get("IDM_ENGINE_PATH")
        os.environ["IDM_ENGINE_PATH"] = "/nonexistent/idm_engine"
        try:
            task = DownloadTask(self.base + "/data/1000", self.tmp)
            task.start()
            self.assertTrue(task.wait(10))
        finally:
            if old is None:
                del os.environ["IDM_ENGINE_PATH"]
            else:
                os.environ["IDM_ENGINE_PATH"] = old
        self.assertEqual(task.state, TaskState.FAILED)
        self.assertIn("make -C native", task.error_message)


if __name__ == "__main__":
    unittest.main()
