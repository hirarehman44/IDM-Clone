"""Custom exceptions used by the download engine.

Every error carries a human-readable message (shown in the GUI) and a
``retriable`` flag that tells a worker thread whether it makes sense to
reconnect and try again (e.g. a dropped connection) or to give up
immediately (e.g. HTTP 404).
"""


class DownloadError(Exception):
    """Base class for all download-related errors."""

    def __init__(self, message, retriable=False):
        super().__init__(message)
        self.retriable = retriable


class InvalidURLError(DownloadError):
    """The URL is empty, malformed or uses an unsupported protocol."""


class ServerError(DownloadError):
    """The server answered with an unexpected HTTP status code."""

    def __init__(self, status, reason="", retriable=None):
        if retriable is None:
            # 5xx (server trouble) and 429 (rate limit) are worth retrying.
            retriable = status >= 500 or status == 429
        hint = {
            400: "Bad request",
            401: "Authentication required",
            403: "Access forbidden",
            404: "File not found",
            410: "File is gone",
            429: "Too many requests",
        }.get(status, "")
        text = f"Server returned HTTP {status}"
        if hint:
            text += f" ({hint})"
        elif reason:
            text += f" ({reason})"
        super().__init__(text, retriable)
        self.status = status


class NetworkError(DownloadError):
    """DNS failure, refused/reset connection, timeout, TLS problem, ..."""

    def __init__(self, message, retriable=True):
        super().__init__(message, retriable)


class IncompleteDownloadError(NetworkError):
    """The connection closed before the whole byte range was received."""


class DiskError(DownloadError):
    """Writing to / reading from the disk failed (disk full, permissions)."""
