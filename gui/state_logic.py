"""Pure (Tk-free) UI rules - easy to unit test.

``button_states(state)`` says which of the buttons are enabled for a given
task state.  ``mode`` is one of the TaskState values, or "Benchmark".
"""

from downloader.models import TaskState

BENCHMARK = "Benchmark"

_ALL_OFF = dict(download=False, pause=False, resume=False, cancel=False, compare=False)


def button_states(mode):
    if mode in (None, TaskState.IDLE, TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELLED):
        return dict(download=True, pause=False, resume=False, cancel=False, compare=True)
    if mode == TaskState.PROBING:
        return dict(_ALL_OFF, cancel=True)
    if mode == TaskState.DOWNLOADING:
        return dict(_ALL_OFF, pause=True, cancel=True)
    if mode == TaskState.PAUSED:
        return dict(_ALL_OFF, resume=True, cancel=True)
    if mode == BENCHMARK:
        return dict(_ALL_OFF, cancel=True)
    return dict(_ALL_OFF)            # merging / cancelling: nothing to click
