"""Small formatting / filesystem helpers shared by the engine and the GUI."""

import os


def human_size(num_bytes):
    """1536 -> '1.50 KB'.  None -> 'Unknown'."""
    if num_bytes is None:
        return "Unknown"
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{int(size)} {unit}" if unit == "B" else f"{size:.2f} {unit}"
        size /= 1024


def human_speed(bytes_per_sec):
    return f"{human_size(bytes_per_sec)}/s"


def format_duration(seconds):
    """83 -> '01:23', 3700 -> '1:01:40'.  None -> '--:--'."""
    if seconds is None or seconds != seconds or seconds == float("inf"):
        return "--:--"
    seconds = int(round(seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def unique_path(path):
    """Return ``path`` or 'name (1).ext', 'name (2).ext', ... if it exists."""
    if not os.path.exists(path):
        return path
    base, ext = os.path.splitext(path)
    counter = 1
    while True:
        candidate = f"{base} ({counter}){ext}"
        if not os.path.exists(candidate):
            return candidate
        counter += 1
