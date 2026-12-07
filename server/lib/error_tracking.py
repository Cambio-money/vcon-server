import logging
import os
from collections import deque
from uuid import UUID

import sentry_sdk
from sentry_sdk.integrations.logging import LoggingIntegration

WORKER_FAILURE_MESSAGE = "vCon worker failed"
WORKER_FAILURE_FIELDS = (
    "phase",
    "error_type",
    "frames",
    "vcon_id",
    "chain",
    "ingress_list",
    "component",
    "action",
)


def log_vcon_id(value):
    """vCon IDs are random UUIDs and safe to log; anything else may be customer content."""
    try:
        return str(UUID(value))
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


def _scrub_event(event, hint):
    # Sentry can also capture errors from a dependency before the worker catches them.
    # Build a fresh event so no rendered log message, breadcrumb text, or exception value is copied.
    safe_event = {
        key: event[key]
        for key in (
            "event_id", "timestamp", "platform", "level", "environment", "release", "dist", "logger",
            "tags", "server_name",
        )
        if key in event
    }
    # Breadcrumb message/data can hold raw log text, so keep only the shape of each crumb.
    if crumbs := event.get("breadcrumbs", {}).get("values"):
        safe_event["breadcrumbs"] = {
            "values": [
                {key: crumb[key] for key in ("category", "type", "level", "timestamp") if key in crumb}
                for crumb in crumbs
            ]
        }
    record = hint.get("log_record")
    if record is not None and record.msg == WORKER_FAILURE_MESSAGE:
        safe_event["logentry"] = {"message": WORKER_FAILURE_MESSAGE}
        safe_event["extra"] = {key: getattr(record, key) for key in WORKER_FAILURE_FIELDS if hasattr(record, key)}
        safe_event["fingerprint"] = [WORKER_FAILURE_MESSAGE, record.phase, record.error_type]
        if frames := safe_event["extra"].get("frames"):
            origin = frames[-1]
            safe_event["fingerprint"].extend([origin["module"] or "<unknown>", origin["function"]])
    elif "exception" in event:
        safe_values = []
        for exception in event["exception"]["values"]:
            safe_exception = {key: exception[key] for key in ("type", "module") if key in exception}
            stack = exception.get("stacktrace", {})
            if stack.get("frames"):
                safe_exception["stacktrace"] = {
                    "frames": [
                        {key: frame[key] for key in ("module", "function", "lineno") if key in frame}
                        for frame in stack["frames"][-8:]
                    ]
                }
            safe_values.append(safe_exception)
        safe_event["exception"] = {"values": safe_values}
    else:
        safe_event["logentry"] = {"message": "vCon worker error (details omitted)"}
    return safe_event


def init_sentry():
    sentry_sdk.init(
        dsn=os.environ["SENTRY_DSN"],
        environment=os.environ["ENV"],
        integrations=[
            LoggingIntegration(
                level=logging.INFO,  # breadcrumbs only; _scrub_event drops their text
                event_level=logging.ERROR,
            )
        ],
        before_send=_scrub_event,
        include_local_variables=False,
        send_default_pii=False,
        traces_sample_rate=0,  # adjust the sample rate in production as needed
    )


def init_error_tracker():
    if os.environ.get("SENTRY_DSN"):
        init_sentry()


def capture_exception(e):
    if os.environ.get("SENTRY_DSN"):
        sentry_sdk.capture_exception(e)
