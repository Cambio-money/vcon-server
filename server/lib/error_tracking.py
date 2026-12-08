from collections import deque
from uuid import UUID

WORKER_FAILURE_MESSAGE = "vCon worker failed"


def log_vcon_id(value):
    """vCon IDs are random UUIDs and safe to log; anything else may be customer content."""
    try:
        return str(UUID(str(value)))
    except (ValueError, AttributeError, TypeError):
        return None


def exception_frames(exc):
    """Keep code locations without exception text, paths, locals or source snippets."""
    frames = deque(maxlen=8)
    tb = exc.__traceback__
    while tb is not None:
        frame = tb.tb_frame
        frames.append(
            {
                "module": frame.f_globals.get("__name__"),
                "function": frame.f_code.co_name,
                "lineno": tb.tb_lineno,
            }
        )
        tb = tb.tb_next
    return list(frames)
