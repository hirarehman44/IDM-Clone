"""Automated tests for the download engine (no internet needed).

Run from the project root:   python -m unittest discover -v
"""

import hashlib
import os
import shutil
import tempfile
import time
import unittest

from downloader.benchmark import Benchmark
from downloader.errors import InvalidURLError
from downloader.http_client import probe, validate_url
from downloader.manager import DownloadTask, plan_chunks
from downloader.models import TaskState
from tests.test_server import TestServer, synthetic_sha256


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class EngineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = TestServer(0)
        cls.server.start_in_thread()
        cls.base = cls.server.base_url

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="idm_test_")
        self.logs = []

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def download(self, path, chunks=4, timeout=60):
        task = DownloadTask(self.base + path, self.tmp, num_chunks=chunks, log_callback=self.logs.append)
        task.start()
        self.assertTrue(task.wait(timeout), "task did not finish in time")
        return task

    # ---- planning ---------------------------------------------------------
    def test_plan_chunks_exact_cover(self):
        for size in (4, 5, 10, 1_000_003, 999_999_999):
            ranges = plan_chunks(size, True, 4)
            self.assertEqual(len(ranges), 4)
            self.assertEqual(ranges[0][0], 0)
            self.assertEqual(ranges[-1][1], size - 1)
            for (_, prev_end), (next_start, _) in zip(ranges, ranges[1:]):
                self.assertEqual(next_start, prev_end + 1)   # no gap, no overlap

    # ---- probing ----------------------------------------------------------
    def test_probe_range_supported(self):
        info = probe(self.base + "/data/1000003")
        self.assertTrue(info.supports_range)
        self.assertEqual(info.size, 1000003)
        self.assertEqual(info.filename, "test_1000003.bin")

    def test_probe_range_not_supported(self):
        info = probe(self.base + "/data/5000?norange=1")
        self.assertFalse(info.supports_range)
        self.assertEqual(info.size, 5000)

    # ---- core requirement: 4 chunks, 4 threads, correct reassembly ---------
    def test_four_chunks_correct_reassembly(self):
        size = 1_000_003                      # deliberately not divisible by 4
        task = self.download(f"/data/{size}")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(len(task.chunks), 4)
        self.assertEqual(os.path.getsize(task.dest_path), size)
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(size))
        self.assertFalse(os.path.exists(task.parts_dir), "part files must be removed")
        self.assertEqual(sorted(os.listdir(self.tmp)), ["test_1000003.bin"])

    def test_downloads_really_run_in_parallel(self):
        self.server.max_active = 0
        task = self.download("/data/2000000?rate=2000")     # each chunk takes ~0.25 s
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertGreaterEqual(self.server.max_active, 4,
                                "server never saw 4 simultaneous connections")
        names = {line.split("[")[2].split("]")[0] for line in self.logs if "] [chunk-" in line}
        self.assertEqual(names, {"chunk-1", "chunk-2", "chunk-3", "chunk-4"})

    # ---- fallbacks ---------------------------------------------------------
    def test_no_range_support_falls_back_to_single_connection(self):
        task = self.download("/data/300001?norange=1")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(len(task.chunks), 1)
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(300001))

    def test_unknown_size_stream(self):
        task = self.download("/data/200003?norange=1&nolen=1")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(200003))

    def test_tiny_and_empty_files(self):
        task = self.download("/data/3")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(3))
        task = self.download("/data/0")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(os.path.getsize(task.dest_path), 0)

    def test_redirect_is_followed(self):
        task = self.download("/redirect?to=/data/500000")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(500000))

    def test_existing_file_is_not_overwritten(self):
        first = self.download("/data/1000")
        second = self.download("/data/1000")
        self.assertNotEqual(first.dest_path, second.dest_path)
        self.assertTrue(second.dest_path.endswith("(1).bin"))

    # ---- pause / resume / cancel -------------------------------------------
    def test_pause_and_resume_keep_data_intact(self):
        size = 2_400_000
        task = DownloadTask(self.base + f"/data/{size}?rate=600", self.tmp, log_callback=self.logs.append)
        task.start()
        deadline = time.time() + 10
        while task.snapshot().downloaded < 150_000 and time.time() < deadline:
            time.sleep(0.05)
        self.assertTrue(task.pause())
        time.sleep(0.6)                                   # let in-flight reads settle
        frozen = task.snapshot().downloaded
        time.sleep(1.0)
        self.assertEqual(task.snapshot().downloaded, frozen, "bytes kept arriving while paused")
        self.assertEqual(task.state, TaskState.PAUSED)
        self.assertEqual(task.snapshot().speed, 0.0)
        self.assertTrue(task.resume())
        self.assertTrue(task.wait(60))
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(size))

    def test_cancel_removes_temporary_files(self):
        task = DownloadTask(self.base + "/data/5000000?rate=500", self.tmp, log_callback=self.logs.append)
        task.start()
        while task.snapshot().downloaded < 50_000:
            time.sleep(0.05)
        started = time.time()
        task.cancel()
        self.assertTrue(task.wait(10))
        self.assertLess(time.time() - started, 5, "cancel should be quick")
        self.assertEqual(task.state, TaskState.CANCELLED)
        self.assertEqual(os.listdir(self.tmp), [], "no leftovers expected")

    def test_cancel_while_paused(self):
        task = DownloadTask(self.base + "/data/3000000?rate=500", self.tmp)
        task.start()
        while task.snapshot().downloaded < 50_000:
            time.sleep(0.05)
        task.pause()
        time.sleep(0.4)
        task.cancel()
        self.assertTrue(task.wait(10))
        self.assertEqual(task.state, TaskState.CANCELLED)
        self.assertEqual(os.listdir(self.tmp), [])

    # ---- error handling ----------------------------------------------------
    def test_invalid_urls(self):
        for bad in ("", "   ", "ftp://example.com/a.zip", "http://", "http://host:abc/x"):
            with self.assertRaises(InvalidURLError, msg=bad):
                validate_url(bad)

    def test_http_404(self):
        task = self.download("/status/404")
        self.assertEqual(task.state, TaskState.FAILED)
        self.assertIn("404", task.error_message)

    def test_server_down(self):
        task = DownloadTask("http://127.0.0.1:1/file.bin", self.tmp)
        task.start()
        self.assertTrue(task.wait(30))
        self.assertEqual(task.state, TaskState.FAILED)
        self.assertIn("refused", task.error_message.lower())

    def test_unresolvable_host(self):
        task = DownloadTask("http://no-such-host.invalid/file.bin", self.tmp)
        task.start()
        self.assertTrue(task.wait(30))
        self.assertEqual(task.state, TaskState.FAILED)
        self.assertIn("resolve", task.error_message.lower())

    def test_interrupted_connections_are_retried(self):
        self.server.flaky_remaining = 4
        size = 2_000_001
        task = self.download(f"/data/{size}?flaky=1")
        self.assertEqual(task.state, TaskState.COMPLETED, task.error_message)
        self.assertTrue(any("Retry" in line for line in self.logs), "expected retry messages")
        self.assertEqual(sha256_of(task.dest_path), synthetic_sha256(size))

    # ---- performance comparison -------------------------------------------
    def test_four_threads_are_faster_than_one(self):
        bench = Benchmark(self.base + "/data/2000000?rate=1000")
        bench.start()
        self.assertTrue(bench.finished.wait(60))
        self.assertIsNone(bench.error)
        one, four = bench.results
        self.assertGreater(one.seconds / four.seconds, 2.0,
                           f"1 thread {one.seconds:.2f}s vs 4 threads {four.seconds:.2f}s")


if __name__ == "__main__":
    unittest.main()
