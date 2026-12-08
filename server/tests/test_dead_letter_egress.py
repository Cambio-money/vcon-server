import importlib.util
import json
import logging.config
import signal
import sys
from types import ModuleType, SimpleNamespace

import dotenv

from vcon import Vcon

VCON_ID = "fdfc00d9-4add-4b8a-a20a-ccb151e91654"


class _SpaceAndTimeTable:
    inserted = []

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

    def list_of_dicts(self, list_of_dicts):
        type(self).inserted.append(list_of_dicts)
        return True, "ok"


class _SpaceAndTime:
    def __init__(self, *args, **kwargs):
        self.user = SimpleNamespace(access_expired=False)

    def authenticate(self):
        return True, "ok"


def _import_spaceandtime(monkeypatch):
    # The SDK authenticates at import and is not a project dependency.
    import storage.base as storage_base

    sdk = ModuleType("spaceandtime")
    sdk.SpaceAndTime = _SpaceAndTime
    sdk.SXTTable = _SpaceAndTimeTable
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *_args, **_kwargs: None)
    monkeypatch.setitem(sys.modules, "spaceandtime", sdk)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(storage_base, "_imported_modules", dict(storage_base._imported_modules))
    spec = importlib.util.find_spec("storage.spaceandtime")
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "storage.spaceandtime", module)
    spec.loader.exec_module(module)
    return module


def test_spaceandtime_save_uses_real_vcon(monkeypatch):
    sxt = _import_spaceandtime(monkeypatch)
    record = Vcon(
        {
            "uuid": VCON_ID,
            "vcon": "0.0.1",
            "created_at": "2024-01-02T03:04:05.000+00:00",
            "subject": "adapter-shape",
            "parties": [{"role": "caller"}],
        }
    )
    _SpaceAndTimeTable.inserted = []
    monkeypatch.setattr(sxt, "VconRedis", lambda: SimpleNamespace(get_vcon=lambda _id: record))

    saved = sxt.save(VCON_ID)

    assert saved == record.uuid
    assert len(_SpaceAndTimeTable.inserted) == 1
    [row] = _SpaceAndTimeTable.inserted[0]
    assert row["uuid"] == record.uuid
    assert row["vcon"] == record.vcon
    assert row["created_at"] == record.created_at
    assert row["subject"] == record.subject
    assert json.loads(row["vcon_json"])["parties"] == record.parties


def test_storage_failure_then_reprocess_publishes_egress_at_most_once(monkeypatch):
    monkeypatch.delenv("SENTRY_DSN", raising=False)
    monkeypatch.delenv("DD_API_KEY", raising=False)
    monkeypatch.setattr(signal, "signal", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(logging.config, "fileConfig", lambda *_args, **_kwargs: None)
    import main as worker

    ingress_list = "test_ingress"
    egress_list = "test_egress"
    dlq_name = worker.get_ingress_list_dlq_name(ingress_list)
    queue = [(ingress_list, VCON_ID)]
    pushed = []
    attempts = {"n": 0}
    requeues = {"n": 0}

    def save(_vcon_id):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("storage failed")

    def blpop(_lists, timeout):
        if not queue:
            worker.shutdown_requested = True
            return None
        return queue.pop(0)

    def lpush(key, value):
        pushed.append((key, value))
        # post_dlq_reprocess moves the dead-letter item back onto the ingress list.
        if key == dlq_name and requeues["n"] < 1:
            requeues["n"] += 1
            queue.append((ingress_list, value))

    monkeypatch.setattr(worker, "shutdown_requested", False)
    monkeypatch.setattr(worker.follower, "start_followers", lambda: None)
    monkeypatch.setattr(worker, "stats_gauge", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "stats_count", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        worker,
        "get_config",
        lambda: {
            "chains": {
                "test_chain": {
                    "ingress_lists": [ingress_list],
                    "egress_lists": [egress_list],
                    "links": [],
                    "storages": ["spaceandtime"],
                }
            },
            "links": {},
        },
    )
    monkeypatch.setattr(
        worker,
        "r",
        SimpleNamespace(blpop=blpop, llen=lambda _name: 0, lpush=lpush),
    )
    monkeypatch.setattr(worker, "Storage", lambda *_args, **_kwargs: SimpleNamespace(save=save))

    worker.main()

    names = [item[0] for item in pushed]
    egress_pushes = [item for item in pushed if item[0] == egress_list]
    assert attempts["n"] == 2
    assert (dlq_name, VCON_ID) in pushed
    assert egress_pushes == [(egress_list, VCON_ID)]
    assert names.index(dlq_name) < names.index(egress_list)
