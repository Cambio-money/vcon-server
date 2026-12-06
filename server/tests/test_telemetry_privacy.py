import json
import logging
import logging.config
import signal
from functools import partial
from types import SimpleNamespace
from uuid import UUID

import dotenv
import pytest
import sentry_sdk
from fastapi.testclient import TestClient
from sentry_sdk.transport import Transport

TEL = "+1-202-555-0101"
EMAIL = "fake-member@example.invalid"
NAME = "Synthetic Member"
MATCH_ID = "fdfc00d9-4add-4b8a-a20a-ccb151e91654"
OTHER_ID = "9d070eeb-f29d-4183-883f-50211f5e4710"
PRIVATE_ERROR = f"synthetic provider body: {TEL} {EMAIL} {NAME}"


@pytest.fixture(autouse=True)
def isolate_imports(monkeypatch):
    # Import the real handlers without reconfiguring pytest's logging or loading local credentials.
    monkeypatch.setattr(logging.config, "fileConfig", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(signal, "signal", lambda *_args, **_kwargs: None)
    monkeypatch.delenv("SENTRY_DSN", raising=False)
    monkeypatch.delenv("DD_API_KEY", raising=False)
    monkeypatch.delenv("VCON_STORAGE", raising=False)
    monkeypatch.delenv("CONSERVER_API_TOKEN", raising=False)
    monkeypatch.delenv("CONSERVER_API_TOKEN_FILE", raising=False)
    monkeypatch.setenv("REDIS_URL", "redis://localhost")


def _formatted(record, fields):
    formatter = logging.Formatter(" ".join(["%(message)s", *(f"%({field})s" for field in fields)]))
    return formatter.format(record)


class SearchRedis:
    def __init__(self, fail):
        self.fail = fail
        self.lookups = []

    async def smembers(self, key):
        self.lookups.append(key)
        if self.fail:
            raise RuntimeError(f"{PRIVATE_ERROR} {key}")
        return {
            "tel:" + TEL: {MATCH_ID, OTHER_ID},
            "mailto:" + EMAIL: {MATCH_ID},
            "name:" + NAME: {MATCH_ID, OTHER_ID},
        }.get(key, set())


@pytest.mark.parametrize(
    ("params", "fail", "status", "fields", "lookups", "body", "count", "error"),
    [
        (
            {"tel": TEL, "mailto": EMAIL, "name": NAME},
            False,
            200,
            ["tel", "mailto", "name"],
            ["tel:" + TEL, "mailto:" + EMAIL, "name:" + NAME],
            [MATCH_ID],
            1,
            None,
        ),
        ({"name": ""}, False, 200, ["name"], [], [], 0, None),
        ({"name": "unknown"}, False, 200, ["name"], ["name:unknown"], [], 0, None),
        ({}, False, 400, [], [], {"detail": "At least one search parameter must be provided"}, None, None),
        (
            {"tel": TEL, "mailto": EMAIL, "name": NAME},
            True,
            500,
            ["tel", "mailto", "name"],
            [f"tel:{TEL}"],
            {"detail": "An error occurred during the search"},
            None,
            "RuntimeError",
        ),
    ],
)
def test_search_telemetry(monkeypatch, caplog, params, fail, status, fields, lookups, body, count, error):
    import api

    redis = SearchRedis(fail)
    monkeypatch.setattr(api, "redis_async", redis, raising=False)
    monkeypatch.setattr(api, "api_keys", [])
    caplog.set_level(logging.WARNING, logger="httpx")
    caplog.set_level(logging.INFO, logger="api")

    # Avoid ASGI lifespan (which opens Redis); the real route handles HTTP serialization.
    client = TestClient(api.app)
    try:
        response = client.get("/vcons/search", params=params)
    finally:
        client.close()
    assert response.status_code == status
    assert response.json() == body
    assert redis.lookups == lookups
    [record] = [r for r in caplog.records if r.getMessage() == "vCon search completed"]
    assert UUID(record.request_id).version == 4
    assert (record.search_fields, record.result_count, record.status_code, record.error_type) == (
        fields,
        count,
        status,
        error,
    )
    assert record.duration_ms >= 0
    output = _formatted(
        record, ("request_id", "search_fields", "result_count", "status_code", "duration_ms", "error_type")
    )
    assert not any(value in output for value in (TEL, EMAIL, NAME, MATCH_ID, OTHER_ID, PRIVATE_ERROR, "Traceback"))


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("/vcons/search?name=Synthetic%20Member", "/vcons/search"),
        ("/api/vcons/search/?mailto=fake-member%40example.invalid", "/api/vcons/search/"),
        ("/config?unrelated=test", "/config?unrelated=test"),
    ],
)
def test_uvicorn_search_access_log_removes_query_string(target, expected):
    import api

    logger = logging.getLogger("uvicorn.access")
    assert any(isinstance(f, api._SearchAccessLogFilter) for f in logger.filters)
    record = logger.makeRecord(
        logger.name,
        logging.INFO,
        "protocol.py",
        1,
        '%s - "%s %s HTTP/%s" %d',
        ("local", "GET", target, "1.1", 200),
        None,
    )
    assert logger.filter(record)
    assert logging.Formatter().format(record) == f'local - "GET {expected} HTTP/1.1" 200'


@pytest.mark.parametrize(("phase", "vcon_id", "expected_id"), [("link", MATCH_ID, MATCH_ID), ("storage", NAME, None)])
def test_worker_failure_has_safe_context_and_preserves_dlq(monkeypatch, caplog, phase, vcon_id, expected_id):
    import main as worker

    ingress_list = "test_ingress"
    pushed = []
    popped = iter([(ingress_list, vcon_id), None])

    def blpop(_lists, timeout):
        item = next(popped)
        if item is None:
            worker.shutdown_requested = True
        return item

    def fail(*_args):
        raise RuntimeError(PRIVATE_ERROR)

    monkeypatch.setattr(worker, "shutdown_requested", False)
    monkeypatch.setattr(worker.follower, "start_followers", lambda: None)
    monkeypatch.setattr(
        worker,
        "r",
        SimpleNamespace(blpop=blpop, llen=lambda _: 0, lpush=lambda *args: pushed.append(args)),
    )
    monkeypatch.setattr(
        worker,
        "get_config",
        lambda: {
            "chains": {
                "test_chain": {
                    "ingress_lists": [ingress_list],
                    "links": ["test_link"] if phase == "link" else [],
                    "storages": ["test_storage"] if phase == "storage" else [],
                }
            },
            "links": {"test_link": {"module": "fake_plugin"}},
        },
    )
    monkeypatch.setattr(worker, "imported_modules", {"fake_plugin": SimpleNamespace(run=fail)})
    monkeypatch.setattr(worker, "Storage", lambda *_: SimpleNamespace(save=fail))
    caplog.set_level(logging.INFO, logger="main")

    worker.main()

    assert pushed == [(worker.get_ingress_list_dlq_name(ingress_list), vcon_id)]
    [record] = [r for r in caplog.records if r.levelno == logging.ERROR and r.name == "main"]
    assert record.phase == phase
    assert record.component == f"test_{phase}"
    assert record.error_type == "RuntimeError"
    assert record.chain == "test_chain"
    assert record.ingress_list == ingress_list
    assert record.vcon_id == expected_id
    assert record.action == "dlq"
    assert record.frames[-1]["function"] == "fail"
    assert all(set(frame) == {"module", "function", "lineno"} for frame in record.frames)
    output = _formatted(
        record, ("phase", "component", "error_type", "chain", "ingress_list", "vcon_id", "action", "frames")
    )
    log_text = output + caplog.text
    assert not any(value in log_text for value in (TEL, EMAIL, NAME, PRIVATE_ERROR, "Traceback"))


def test_sentry_preserves_diagnostics_without_raw_event_or_breadcrumb(monkeypatch):
    from lib import error_tracking

    delivered = []

    class MemoryTransport(Transport):
        def capture_event(self, event):
            delivered.append(event)

        def capture_envelope(self, envelope):
            if event := envelope.get_event():
                delivered.append(event)

    monkeypatch.setenv("SENTRY_DSN", "https://public@example.invalid/1")
    monkeypatch.setenv("ENV", "test")
    options = dict(transport=MemoryTransport(), default_integrations=False)
    original_init = sentry_sdk.init
    monkeypatch.setattr(sentry_sdk, "init", partial(original_init, **options))

    scope = sentry_sdk.get_global_scope()
    previous_client = scope.client
    error_tracking.init_sentry()
    try:
        assert sentry_sdk.get_client().options["traces_sample_rate"] == 0
        sentry_sdk.add_breadcrumb(message=PRIVATE_ERROR, data={"body": PRIVATE_ERROR})
        logger = logging.getLogger("test.sentry-privacy")
        try:
            raise RuntimeError(PRIVATE_ERROR)
        except RuntimeError as exc:
            sentry_sdk.capture_exception(exc)
            logger.error(
                error_tracking.WORKER_FAILURE_MESSAGE,
                extra={
                    "phase": "link",
                    "error_type": type(exc).__name__,
                    "frames": error_tracking.exception_frames(exc),
                },
            )
        logger.error("Upstream error: %s", PRIVATE_ERROR, extra={"response": PRIVATE_ERROR})
    finally:
        scope.client.close()
        scope.set_client(previous_client)

    exception, worker, dependency = delivered
    frame = exception["exception"]["values"][0]["stacktrace"]["frames"][-1]
    assert frame["function"] == "test_sentry_preserves_diagnostics_without_raw_event_or_breadcrumb"
    assert worker["extra"]["error_type"] == "RuntimeError"
    assert worker["extra"]["phase"] == "link"
    assert dependency["logger"] == "test.sentry-privacy"
    output = json.dumps(delivered)
    assert not any(value in output for value in (TEL, EMAIL, NAME, PRIVATE_ERROR, "breadcrumbs", '"vars"'))
