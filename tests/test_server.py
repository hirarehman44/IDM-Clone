"""A tiny local HTTP server used for offline, repeatable testing.

Run it yourself for demos:   python -m tests.test_server --port 8000

URLs (``<size>`` is in bytes; content is deterministic pseudo-random data):

  /data/<size>                    normal file, full Range support
  /data/<size>?rate=500           limit every connection to 500 KB/s
                                  (4 connections => ~4x total speed -> great for the demo!)
  /data/<size>?norange=1          server ignores Range (always 200)
  /data/<size>?norange=1&nolen=1  ... and sends no Content-Length (unknown size)
  /data/<size>?flaky=1            first 4 range requests are cut mid-way (tests retry)
  /redirect?to=/data/<size>       302 redirect
  /status/404                     returns the given HTTP status
"""

import argparse
import hashlib
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

BLOCK = 4096


def _block(k):
    return hashlib.shake_128(k.to_bytes(8, "big")).digest(BLOCK)


def synthetic_bytes(start, length):
    """Bytes [start, start+length) of the virtual file (random access)."""
    out = bytearray()
    pos, end = start, start + length
    while pos < end:
        k, off = divmod(pos, BLOCK)
        piece = _block(k)[off: off + (end - pos)]
        out += piece
        pos += len(piece)
    return bytes(out)


def synthetic_sha256(size):
    digest = hashlib.sha256()
    for k in range((size + BLOCK - 1) // BLOCK):
        digest.update(_block(k)[: min(BLOCK, size - k * BLOCK)])
    return digest.hexdigest()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"      # one request per connection, close afterwards

    def log_message(self, fmt, *args):
        if getattr(self.server, "verbose", False):
            super().log_message(fmt, *args)

    def do_GET(self):
        parts = urlsplit(self.path)
        query = {k: v[0] for k, v in parse_qs(parts.query).items()}
        match = re.fullmatch(r"/data/(\d+)", parts.path)
        status = re.fullmatch(r"/status/(\d+)", parts.path)
        if parts.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", query.get("to", "/"))
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif match:
            self._serve(int(match.group(1)), query)
        elif status:
            self.send_error(int(status.group(1)))
        else:
            self.send_error(404)

    def _serve(self, size, query):
        srv = self.server
        with srv.lock:
            srv.active += 1
            srv.max_active = max(srv.max_active, srv.active)
            srv.request_count += 1
        try:
            self._serve_inner(size, query)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        finally:
            with srv.lock:
                srv.active -= 1

    def _serve_inner(self, size, query):
        srv = self.server
        rate = float(query.get("rate", 0))             # KB/s per connection
        support_range = "norange" not in query
        send_length = "nolen" not in query
        start, end, code = 0, size - 1, 200

        header = self.headers.get("Range")
        if header and support_range:
            m = re.fullmatch(r"bytes=(\d*)-(\d*)", header.strip())
            if m:
                s, e = m.groups()
                if s == "":
                    start, end = max(0, size - int(e)), size - 1
                else:
                    start = int(s)
                    end = min(int(e), size - 1) if e else size - 1
                if size == 0 or start >= size or start > end:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                code = 206

        length = end - start + 1 if size else 0
        self.send_response(code)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Disposition", f'attachment; filename="test_{size}.bin"')
        if support_range:
            self.send_header("Accept-Ranges", "bytes")
        if code == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        if send_length:
            self.send_header("Content-Length", str(length))
        self.end_headers()

        cut_at = None
        if "flaky" in query and length > 1:
            with srv.lock:
                if srv.flaky_remaining > 0:
                    srv.flaky_remaining -= 1
                    cut_at = length // 2

        sent, step = 0, 16 * 1024
        while sent < length:
            if cut_at is not None and sent >= cut_at:
                return                                  # drop the connection mid-body
            n = min(step, length - sent)
            if cut_at is not None:
                n = min(n, cut_at - sent) or 1
            self.wfile.write(synthetic_bytes(start + sent, n))
            sent += n
            if rate:
                time.sleep(n / (rate * 1024.0))


class TestServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, port=0, host="127.0.0.1"):
        super().__init__((host, port), Handler)
        self.lock = threading.Lock()
        self.active = 0
        self.max_active = 0
        self.request_count = 0
        self.flaky_remaining = 4
        self.verbose = False

    @property
    def base_url(self):
        return f"http://{self.server_address[0]}:{self.server_address[1]}"

    def start_in_thread(self):
        thread = threading.Thread(target=self.serve_forever, daemon=True)
        thread.start()
        return thread


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Local Range-capable test server")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    server = TestServer(args.port, args.host)
    server.verbose = True
    print(f"Test server running on {server.base_url}")
    print("Try:  " + server.base_url + "/data/20000000?rate=500")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nBye")
