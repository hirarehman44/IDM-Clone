"""Plain data classes shared by the engine and the GUI."""

from dataclasses import dataclass, field


class TaskState:
    IDLE = "Idle"
    PROBING = "Contacting server"
    DOWNLOADING = "Downloading"
    PAUSED = "Paused"
    MERGING = "Merging chunks"
    COMPLETED = "Completed"
    FAILED = "Failed"
    CANCELLING = "Cancelling"
    CANCELLED = "Cancelled"

    TERMINAL = (COMPLETED, FAILED, CANCELLED)


class ChunkState:
    PENDING = "Waiting"
    DOWNLOADING = "Downloading"
    PAUSED = "Paused"
    RETRYING = "Retrying"
    DONE = "Done"
    ERROR = "Error"
    STOPPED = "Stopped"


class Chunk:
    """One byte range [start, end] (inclusive) of the remote file.

    ``end`` is ``None`` when the file size is unknown (single stream).
    Each chunk is written by exactly ONE worker thread into its own part
    file, so no two threads ever write to the same file.
    """

    def __init__(self, index, start, end, part_path):
        self.index = index
        self.start = start
        self.end = end
        self.part_path = part_path
        self.downloaded = 0          # bytes of this chunk already on disk
        self.state = ChunkState.PENDING
        self.error = None
        self.conn = None             # live connection (used to abort on cancel)

    @property
    def length(self):
        return None if self.end is None else self.end - self.start + 1

    @property
    def is_complete(self):
        return self.length is not None and self.downloaded >= self.length


@dataclass
class ChunkSnapshot:
    index: int
    start: int
    end: object
    downloaded: int
    length: object
    state: str

    @property
    def percent(self):
        if not self.length:
            return 0.0
        return min(100.0, self.downloaded * 100.0 / self.length)


@dataclass
class Snapshot:
    """A consistent, read-only copy of the task's progress (for the GUI)."""

    state: str = TaskState.IDLE
    filename: str = ""
    dest_path: str = ""
    size: object = None
    supports_range: object = None
    downloaded: int = 0
    percent: float = 0.0
    speed: float = 0.0
    eta: object = None
    elapsed: float = 0.0
    error: object = None
    chunks: list = field(default_factory=list)
