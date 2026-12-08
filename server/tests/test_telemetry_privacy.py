import io
import json
import logging
import logging.config
import signal
import sys
from functools import partial
from types import ModuleType, SimpleNamespace
from uuid import UUID

import dotenv
import pytest
import sentry_sdk
from fastapi.testclient import TestClient
from pythonjsonlogger.jsonlogger import JsonFormatter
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


def _production_stdout():
    # logging.conf writes JSON to stdout; extras are how safe metadata survives that render.
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setLevel(logging.INFO)
    handler.setFormatter(JsonFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    root.addHandler(handler)
    return stream, handler, root


def _stdout_events(stream):
    return [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]


def _assert_canary_absent(rendered):
    assert not any(value in rendered for value in (TEL, EMAIL, NAME, PRIVATE_ERROR, "Traceback"))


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
            "name:stale": {MATCH_ID, PRIVATE_ERROR},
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
            {"name": "stale"},
            False,
            500,
            ["name"],
            ["name:stale"],
            {"detail": "An error occurred during the search"},
            None,
            "ValueError",
        ),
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
    output += caplog.text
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


@pytest.mark.parametrize("bad_date", [True, False], ids=["invalid-dialog-date", "mongo-write-failure"])
def test_mongo_save_propagates_failures_without_raw_logs(monkeypatch, caplog, bad_date):
    from storage import mongo

    mongo_password = "synthetic-mongo-password"
    mongo_url = f"mongodb://synthetic-user:{mongo_password}@mongo.example.invalid:27017/"
    opts = {**mongo.default_options, "url": mongo_url}
    connections = []
    writes = []
    write_error = RuntimeError(PRIVATE_ERROR)
    date = "2024-01-02T03:04:05.000Z"
    vcon = SimpleNamespace(
        uuid=MATCH_ID,
        to_dict=lambda: {"created_at": date, "dialog": [{"start": PRIVATE_ERROR if bad_date else date}]},
    )

    def update_one(*args, **kwargs):
        writes.append(args)
        raise write_error

    client = {"conserver": {"vcons": SimpleNamespace(update_one=update_one)}}

    def connect(url):
        connections.append(url)
        return client

    monkeypatch.setattr(mongo.pymongo, "MongoClient", connect)
    monkeypatch.setattr(mongo, "VconRedis", lambda: SimpleNamespace(get_vcon=lambda _id: vcon))
    caplog.set_level(logging.INFO, logger=mongo.__name__)

    with pytest.raises(ValueError if bad_date else RuntimeError) as raised:
        mongo.save(MATCH_ID, opts)

    assert connections == [mongo_url]
    assert len(writes) == (0 if bad_date else 1)
    if not bad_date:
        assert raised.value is write_error
    assert mongo_password not in caplog.text
    assert not any(value in caplog.text for value in (TEL, EMAIL, NAME, PRIVATE_ERROR, "Traceback"))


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

    def fail_link():
        raise RuntimeError(PRIVATE_ERROR)

    def fail_other_link():
        raise RuntimeError(PRIVATE_ERROR)

    scope = sentry_sdk.get_global_scope()
    previous_client = scope.client
    error_tracking.init_sentry()
    try:
        assert sentry_sdk.get_client().options["traces_sample_rate"] == 0
        sentry_sdk.add_breadcrumb(message=PRIVATE_ERROR, data={"body": PRIVATE_ERROR})
        logger = logging.getLogger("test.sentry-privacy")
        for fail in (fail_link, fail_other_link):
            try:
                fail()
            except RuntimeError as exc:
                if fail is fail_link:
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

    exception, worker, other_worker, dependency = delivered
    frame = exception["exception"]["values"][0]["stacktrace"]["frames"][-1]
    assert frame["function"] == "fail_link"
    assert worker["extra"]["error_type"] == "RuntimeError"
    assert worker["extra"]["phase"] == "link"
    assert worker["fingerprint"] == [
        error_tracking.WORKER_FAILURE_MESSAGE,
        "link",
        "RuntimeError",
        __name__,
        "fail_link",
    ]
    assert other_worker["fingerprint"] == [*worker["fingerprint"][:-1], "fail_other_link"]
    assert dependency["logger"] == "test.sentry-privacy"
    output = json.dumps(delivered)
    assert not any(value in output for value in (TEL, EMAIL, NAME, PRIVATE_ERROR, '"vars"'))


def test_elasticsearch_index_failure_omits_canary_from_stdout(monkeypatch, caplog):
    # Plugin dirs left on sys.path make the storage plugin shadow the real elasticsearch SDK.
    monkeypatch.setattr(sys, "path", [p for p in sys.path if not p.endswith(("/links", "/storage"))])
    monkeypatch.delitem(sys.modules, "elasticsearch", raising=False)
    monkeypatch.delitem(sys.modules, "storage.elasticsearch", raising=False)
    from storage import elasticsearch as es

    indexed = []

    class FakeElasticsearch:
        def __init__(self, *args, **kwargs):
            self.kwargs = kwargs

        def index(self, **kwargs):
            indexed.append(kwargs)
            raise RuntimeError(PRIVATE_ERROR)

    vcon = SimpleNamespace(
        to_dict=lambda: {
            "uuid": MATCH_ID,
            "dialog": [{"start": "2024-01-02T03:04:05.000Z", "body": PRIVATE_ERROR}],
            "parties": [{"tel": TEL, "mailto": EMAIL, "name": NAME}],
            "attachments": [],
            "analysis": [],
        },
        find_attachment_by_type=lambda _kind: None,
    )
    monkeypatch.setattr(es.elasticsearch, "Elasticsearch", FakeElasticsearch)
    monkeypatch.setattr(es, "VconRedis", lambda: SimpleNamespace(get_vcon=lambda _id: vcon))
    caplog.set_level(logging.INFO)
    stream, handler, root = _production_stdout()
    try:
        es.save(MATCH_ID, {"cloud_id": PRIVATE_ERROR, "api_key": PRIVATE_ERROR})
    finally:
        root.removeHandler(handler)

    assert indexed and any(TEL in str(call["document"]) for call in indexed)
    rendered = stream.getvalue()
    failures = [event for event in _stdout_events(stream) if event.get("operation") == "index_part"]
    assert failures
    assert all(event["error_type"] == "RuntimeError" for event in failures)
    assert failures[0]["message"] == f"Elasticsearch storage plugin: failed to index part for vCon: {MATCH_ID}"
    assert all(event["vcon_id"] == MATCH_ID for event in failures)
    assert failures[0]["location"]["function"] == "index"
    assert set(failures[0]["location"]) == {"module", "function", "lineno"}
    _assert_canary_absent(rendered)


class _SpaceAndTimeTable:
    seen = []

    def __init__(self, *args, **kwargs):
        self.biscuits = []
        self.columns = {
            "UUID": object(),
            "VCON": object(),
            "CREATED_AT": object(),
            "SUBJECT": object(),
            "VCON_JSON": object(),
        }
        self.insert = self

    def list_of_dicts(self, **kwargs):
        type(self).seen.append(kwargs)
        return False, PRIVATE_ERROR


class _SpaceAndTime:
    def __init__(self, *args, **kwargs):
        self.user = SimpleNamespace(access_expired=False)

    def authenticate(self):
        return False, PRIVATE_ERROR


def _import_spaceandtime(monkeypatch):
    # Optional SDK authenticates at import. Monkeypatch restores modules and sys.path.
    import importlib.util
    import storage.base as storage_base

    sdk = ModuleType("spaceandtime")
    sdk.SpaceAndTime = _SpaceAndTime
    sdk.SXTTable = _SpaceAndTimeTable
    monkeypatch.setitem(sys.modules, "spaceandtime", sdk)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(storage_base, "_imported_modules", dict(storage_base._imported_modules))
    spec = importlib.util.find_spec("storage.spaceandtime")
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "storage.spaceandtime", module)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(("vcon_id", "expected_id"), [(MATCH_ID, MATCH_ID), (NAME, None)], ids=["uuid", "non-uuid"])
def test_worker_dlqs_original_id_when_spaceandtime_save_fails(monkeypatch, caplog, vcon_id, expected_id):
    import storage.base as storage_base
    import main as worker

    from vcon import Vcon

    sxt = _import_spaceandtime(monkeypatch)
    _SpaceAndTimeTable.seen = []
    ingress_list = "test_ingress"
    pushed = []
    popped = iter([(ingress_list, vcon_id), None])
    # Real Vcon: save() reads attributes, and the body must still stay out of logs.
    payload = Vcon(
        {
            "uuid": MATCH_ID,
            "vcon": "0.0.1",
            "created_at": "2024-01-02T03:04:05.000+00:00",
            "subject": PRIVATE_ERROR,
            "parties": [{"tel": TEL, "mailto": EMAIL, "name": NAME}],
        }
    )
    config = {
        "chains": {
            "test_chain": {
                "ingress_lists": [ingress_list],
                "links": [],
                "storages": ["spaceandtime"],
            }
        },
        "links": {},
        "storages": {"spaceandtime": {"module": "storage.spaceandtime"}},
    }

    def blpop(_lists, timeout):
        item = next(popped)
        if item is None:
            worker.shutdown_requested = True
        return item

    monkeypatch.setattr(sxt, "VconRedis", lambda: SimpleNamespace(get_vcon=lambda _id: payload))
    monkeypatch.setattr(worker, "shutdown_requested", False)
    monkeypatch.setattr(worker.follower, "start_followers", lambda: None)
    monkeypatch.setattr(worker, "get_config", lambda: config)
    monkeypatch.setattr(storage_base, "get_config", lambda: config)
    monkeypatch.setattr(
        worker,
        "r",
        SimpleNamespace(blpop=blpop, llen=lambda _: 0, lpush=lambda *args: pushed.append(args)),
    )
    caplog.set_level(logging.INFO)
    stream, handler, root = _production_stdout()
    try:
        with pytest.raises(Exception) as raised:
            sxt.save(vcon_id)
        assert type(raised.value) is Exception
        assert str(raised.value) == PRIVATE_ERROR
        worker.main()
    finally:
        root.removeHandler(handler)

    assert _SpaceAndTimeTable.seen
    assert PRIVATE_ERROR in str(_SpaceAndTimeTable.seen)
    assert pushed == [(worker.get_ingress_list_dlq_name(ingress_list), vcon_id)]
    rendered = stream.getvalue()
    [failure] = [event for event in _stdout_events(stream) if event.get("message") == "vCon worker failed"]
    assert failure["phase"] == "storage"
    assert failure["component"] == "spaceandtime"
    assert failure["error_type"] == "Exception"
    assert failure["action"] == "dlq"
    assert failure["vcon_id"] == expected_id
    assert failure["chain"] == "test_chain"
    assert failure["ingress_list"] == ingress_list
    assert failure["frames"][-1]["function"] == "save"
    assert all(set(frame) == {"module", "function", "lineno"} for frame in failure["frames"])
    _assert_canary_absent(rendered)


def _import_deepgram(monkeypatch):
    # Earlier tests can leave plugin dirs on sys.path, where links/deepgram shadows the SDK.
    monkeypatch.setattr(sys, "path", [p for p in sys.path if not p.endswith(("/links", "/storage"))])
    monkeypatch.delitem(sys.modules, "links.deepgram", raising=False)
    from links import deepgram

    return deepgram


def test_log_vcon_id_keeps_only_uuids():
    from lib.error_tracking import log_vcon_id

    assert log_vcon_id(MATCH_ID) == MATCH_ID
    assert log_vcon_id(UUID(MATCH_ID)) == MATCH_ID
    assert log_vcon_id(NAME) is None
    assert log_vcon_id(None) is None


def test_deepgram_and_storage_logs_carry_vcon_id_only(monkeypatch, caplog):
    import storage.base as storage_base

    deepgram = _import_deepgram(monkeypatch)
    vcon = SimpleNamespace(
        uuid=MATCH_ID,
        analysis=[],
        dialog=[{"type": "recording", "url": "https://example.invalid/" + NAME, "duration": 1}],
    )
    monkeypatch.setattr(
        deepgram, "VconRedis", lambda: SimpleNamespace(get_vcon=lambda _id: vcon, store_vcon=lambda _v: None)
    )
    caplog.set_level(logging.INFO)
    deepgram.run(MATCH_ID, "deepgram")

    wrapped = storage_base.log_metrics(lambda self, vcon_id: None)
    wrapped(SimpleNamespace(storage_name="s", module_name="m"), MATCH_ID)
    caplog.clear()
    wrapped(SimpleNamespace(storage_name="s", module_name="m"), UUID(MATCH_ID))  # api.py passes UUID objects
    assert caplog.text.count(MATCH_ID) == 2
    text = caplog.text
    assert text.count(MATCH_ID) >= 2
    _assert_canary_absent(text)
    assert NAME not in text


def test_deepgram_does_not_log_non_uuid_id(monkeypatch, caplog):
    deepgram = _import_deepgram(monkeypatch)
    monkeypatch.setattr(
        deepgram,
        "VconRedis",
        lambda: SimpleNamespace(get_vcon=lambda _id: SimpleNamespace(dialog=[]), store_vcon=lambda _v: None),
    )
    caplog.set_level(logging.INFO)
    deepgram.run(NAME, "deepgram")
    assert NAME not in caplog.text


def test_get_failures_log_error_type_without_message(monkeypatch, caplog):
    from storage import postgres

    # The fake database is not a peewee Database, so model setup raises inside get()'s try.
    def boom(*_a, **_k):
        raise RuntimeError(PRIVATE_ERROR)

    monkeypatch.setattr(postgres, "PostgresqlExtDatabase", lambda *_a, **_k: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(postgres, "BinaryJSONField", boom)  # raised during model setup, inside get()'s try
    sxt = _import_spaceandtime(monkeypatch)
    monkeypatch.setattr(sxt.sxt.user, "access_expired", True)
    monkeypatch.setattr(sxt.sxt, "authenticate", boom)
    caplog.set_level(logging.INFO)
    opts = {"database": "d", "user": "u", "password": "p", "host": "h", "port": 1}
    postgres.get(MATCH_ID, opts)
    sxt.get(MATCH_ID)
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 2
    assert [r.error_type for r in errors] == ["RuntimeError", "RuntimeError"]
    assert [r.vcon_id for r in errors] == [MATCH_ID, MATCH_ID]
    assert all(MATCH_ID in r.getMessage() for r in errors)
    _assert_canary_absent(caplog.text)


def test_get_failures_drop_free_text_vcon_id(monkeypatch, caplog):
    from storage import postgres

    monkeypatch.setattr(postgres, "PostgresqlExtDatabase", lambda *_a, **_k: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(
        postgres, "BinaryJSONField", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError(PRIVATE_ERROR))
    )
    sxt = _import_spaceandtime(monkeypatch)
    monkeypatch.setattr(sxt.sxt.user, "access_expired", True)
    monkeypatch.setattr(sxt.sxt, "authenticate", lambda: (_ for _ in ()).throw(RuntimeError(PRIVATE_ERROR)))
    caplog.set_level(logging.INFO)
    free_text = "Pat Lee 555-0100"
    postgres.get(free_text, {"database": "d", "user": "u", "password": "p", "host": "h", "port": 1})
    sxt.get(free_text)
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert [r.vcon_id for r in errors] == [None, None]
    assert free_text not in caplog.text
    _assert_canary_absent(caplog.text)


def test_storage_save_logs_carry_vcon_id(monkeypatch, caplog):
    from storage import postgres

    caplog.set_level(logging.INFO)
    monkeypatch.setattr(
        postgres,
        "VconRedis",
        lambda: SimpleNamespace(get_vcon=lambda _id: (_ for _ in ()).throw(RuntimeError(PRIVATE_ERROR))),
    )
    for vcon_id, expected in ((MATCH_ID, MATCH_ID), ("Pat Lee 555-0100", None)):
        caplog.clear()
        with pytest.raises(Exception):
            postgres.save(vcon_id)
        [start] = [r for r in caplog.records if r.getMessage().startswith("Starting the Postgres storage for vCon")]
        assert start.vcon_id == expected
        assert "Pat Lee" not in caplog.text


def test_sentry_keeps_tags_server_name_and_content_free_breadcrumbs():
    from lib.error_tracking import _scrub_event

    crumb = {
        "category": "log",
        "type": "default",
        "level": "info",
        "timestamp": "t",
        "message": PRIVATE_ERROR,
        "data": {"b": NAME},
    }
    event = {
        "level": "error",
        "tags": {"env": "test"},
        "server_name": "host-1",
        "breadcrumbs": {"values": [crumb]},
        "logentry": {"message": PRIVATE_ERROR},
    }
    out = _scrub_event(event, {})
    assert out["tags"] == {"env": "test"}
    assert "server_name" not in out  # sentry fills it from the hostname, which is an IP on Fargate
    assert out["breadcrumbs"]["values"] == [{"category": "log", "type": "default", "level": "info", "timestamp": "t"}]
    assert not any(value in json.dumps(out) for value in (PRIVATE_ERROR, NAME))
