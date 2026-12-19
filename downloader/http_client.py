"""HTTP / socket layer of the download manager.

Python's ``http.client`` is a thin wrapper over a TCP socket: it opens the
socket, writes the raw HTTP request text ("GET /file HTTP/1.1 ...") and parses
the response headers.  We use it (instead of ``requests``) so the whole
project needs **no third-party packages** and so the socket-level behaviour
(timeouts, resets, partial reads) stays visible and controllable.

Public functions
----------------
validate_url(url)          -> cleaned URL or InvalidURLError
open_url(url, headers)     -> (connection, response, final_url)  (follows redirects)
probe(url)                 -> FileInfo   (size, filename, Range support)
map_network_error(exc)     -> NetworkError (nice message)
"""

import http.client
import mimetypes
import posixpath
import re
import socket
import ssl
from dataclasses import dataclass
from urllib.parse import quote, unquote, urljoin, urlsplit

from .errors import InvalidURLError, NetworkError, ServerError

USER_AGENT = "PDC-DownloadManager/1.0 (university lab project)"
REDIRECT_CODES = (301, 302, 303, 307, 308)
MAX_REDIRECTS = 5

_WINDOWS_RESERVED = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


@dataclass
class FileInfo:
    """Everything we learn about the remote file before downloading."""

    url: str              # final URL after redirects
    filename: str
    size: object          # int, or None when the server does not tell us
    supports_range: bool  # True -> server answers "206 Partial Content"
    content_type: str
    status: int           # status of the probe request (206 / 200 / 416)


# --------------------------------------------------------------------------
# URL handling
# --------------------------------------------------------------------------
def validate_url(url):
    """Return a cleaned, ASCII-safe URL or raise InvalidURLError."""
    url = (url or "").strip()
    if not url:
        raise InvalidURLError("Please enter a URL.")
    if "://" not in url:
        url = "https://" + url
    parts = urlsplit(url)
    if parts.scheme.lower() not in ("http", "https"):
        raise InvalidURLError(
            f"Unsupported protocol '{parts.scheme}://'. Only http:// and https:// are supported."
        )
    if not parts.hostname:
        raise InvalidURLError("The URL has no host name (e.g. https://example.com/file.zip).")
    try:
        parts.port  # raises ValueError for e.g. ':abc' or ':99999'
    except ValueError:
        raise InvalidURLError("The URL contains an invalid port number.")
    # http.client only accepts ASCII request targets -> percent-encode the rest
    path = quote(parts.path or "/", safe="/%:@!$&'()*+,;=~-._")
    query = quote(parts.query, safe="=&%:@!$'()*+,;/?~-._")
    rebuilt = f"{parts.scheme.lower()}://{parts.netloc}{path}"
    if query:
        rebuilt += "?" + query
    return rebuilt


# --------------------------------------------------------------------------
# Error translation
# --------------------------------------------------------------------------
def map_network_error(exc, host=""):
    """Convert low-level exceptions into a NetworkError with a clear message."""
    where = f" '{host}'" if host else ""
    if isinstance(exc, ssl.SSLCertVerificationError):
        return NetworkError("SSL certificate verification failed - the site is not trusted.", retriable=False)
    if isinstance(exc, ssl.SSLError):
        return NetworkError(f"SSL/TLS error: {exc}", retriable=False)
    if isinstance(exc, socket.gaierror):
        return NetworkError(f"Cannot resolve host name{where}. Check the URL and your internet connection.")
    if isinstance(exc, ConnectionRefusedError):
        return NetworkError(f"Connection refused by server{where}.")
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return NetworkError("The connection timed out.")
    if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
        return NetworkError("The connection was reset by the server / network.")
    if isinstance(exc, http.client.IncompleteRead):
        return NetworkError("The server closed the connection before sending all data.")
    if isinstance(exc, http.client.HTTPException):
        return NetworkError(f"Invalid or interrupted HTTP response ({type(exc).__name__}).")
    if isinstance(exc, OSError):
        return NetworkError(f"Network error: {exc}")
    return NetworkError(str(exc))


# --------------------------------------------------------------------------
# Opening connections
# --------------------------------------------------------------------------
def _connect_once(url, extra_headers, timeout):
    parts = urlsplit(url)
    host, port = parts.hostname, parts.port
    if parts.scheme == "https":
        conn = http.client.HTTPSConnection(
            host, port, timeout=timeout, context=ssl.create_default_context()
        )
    else:
        conn = http.client.HTTPConnection(host, port, timeout=timeout)

    target = parts.path or "/"
    if parts.query:
        target += "?" + parts.query
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        # Ask for the raw bytes: with gzip the Content-Length / Range offsets
        # would refer to the *compressed* data and chunks could not be joined.
        "Accept-Encoding": "identity",
        "Connection": "close",
    }
    headers.update(extra_headers)
    try:
        conn.request("GET", target, headers=headers)
        response = conn.getresponse()
    except http.client.InvalidURL as exc:
        conn.close()
        raise InvalidURLError(f"Invalid URL: {exc}")
    except Exception as exc:  # socket / ssl / http errors
        conn.close()
        raise map_network_error(exc, host)
    return conn, response


def open_url(url, headers=None, timeout=15):
    """GET ``url`` following up to 5 redirects.

    Returns ``(connection, response, final_url)``.  The caller owns the
    connection and must close it.
    """
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        conn, response = _connect_once(current, headers or {}, timeout)
        if response.status in REDIRECT_CODES:
            location = response.getheader("Location")
            conn.close()
            if not location:
                raise ServerError(response.status, "redirect without Location header")
            current = validate_url(urljoin(current, location))
            continue
        return conn, response, current
    raise ServerError(310, "too many redirects", retriable=False)


# --------------------------------------------------------------------------
# Probing the server
# --------------------------------------------------------------------------
_CONTENT_RANGE = re.compile(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", re.I)


def parse_content_range(value):
    """'bytes 10-19/100' -> (10, 19, 100).  Returns None if unparsable."""
    match = _CONTENT_RANGE.match(value or "")
    if not match:
        return None
    total = None if match.group(3) == "*" else int(match.group(3))
    return int(match.group(1)), int(match.group(2)), total


def sanitize_filename(name):
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "_", name).strip(" .")
    if len(name) > 150:
        stem, ext = posixpath.splitext(name)
        name = stem[: 150 - len(ext)] + ext
    if not name:
        name = "download.bin"
    if name.split(".")[0].upper() in _WINDOWS_RESERVED:
        name = "_" + name
    return name


def _filename_from_headers(response, url):
    disposition = response.getheader("Content-Disposition") or ""
    name = None
    match = re.search(r"filename\*\s*=\s*([^']*)'[^']*'([^;]+)", disposition, re.I)
    if match:
        try:
            name = unquote(match.group(2).strip().strip('"'), encoding=match.group(1) or "utf-8")
        except LookupError:
            name = unquote(match.group(2).strip().strip('"'))
    else:
        match = re.search(r'filename\s*=\s*"?([^";]+)"?', disposition, re.I)
        if match:
            name = match.group(1).strip()
    if not name:
        name = unquote(posixpath.basename(urlsplit(url).path))
    if not name:
        ctype = (response.getheader("Content-Type") or "").split(";")[0].strip()
        name = "download" + (mimetypes.guess_extension(ctype) or ".bin")
    return sanitize_filename(name)


def probe(url, timeout=15):
    """Contact the server and find out size, filename and Range support.

    We send ``GET`` with ``Range: bytes=0-0`` (one byte).  This works even on
    servers that reject HEAD requests:

    * ``206 Partial Content`` + ``Content-Range: bytes 0-0/TOTAL``
          -> Range is supported and TOTAL is the file size.
    * ``200 OK``  -> the server ignored Range (no parallel download possible);
          size comes from ``Content-Length`` when present.
    * ``416``     -> usually an empty (0 byte) file.
    * anything else -> ServerError (404, 403, 500, ...).
    """
    url = validate_url(url)
    conn, response, final_url = open_url(url, {"Range": "bytes=0-0"}, timeout)
    try:
        status = response.status
        size, supports_range = None, False
        if status == 206:
            parsed = parse_content_range(response.getheader("Content-Range"))
            if parsed and parsed[2] is not None:
                size, supports_range = parsed[2], True
            else:
                length = response.getheader("Content-Length")
                size = int(length) if length and length.isdigit() and int(length) > 1 else None
        elif status == 200:
            length = response.getheader("Content-Length")
            size = int(length) if length and length.isdigit() else None
        elif status == 416:
            match = re.match(r"bytes\s+\*/(\d+)", response.getheader("Content-Range") or "")
            if not match:
                raise ServerError(status, response.reason)
            size = int(match.group(1))
        else:
            raise ServerError(status, response.reason)
        return FileInfo(
            url=final_url,
            filename=_filename_from_headers(response, final_url),
            size=size,
            supports_range=supports_range,
            content_type=response.getheader("Content-Type") or "",
            status=status,
        )
    finally:
        conn.close()  # we do not read the body - a single byte at most
