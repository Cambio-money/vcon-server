import pytest

import config
import settings


def _write(tmp_path, monkeypatch, body):
    path = tmp_path / "config.yml"
    path.write_text(body)
    monkeypatch.setattr(settings, "CONSERVER_CONFIG_FILE", str(path))


def test_env_reference_is_resolved(tmp_path, monkeypatch):
    _write(tmp_path, monkeypatch, "storages:\n  postgres:\n    options:\n      password: ${TEST_PG_PASSWORD}\n")
    monkeypatch.setenv("TEST_PG_PASSWORD", "from-env")

    assert config.get_config()["storages"]["postgres"]["options"]["password"] == "from-env"


def test_unset_env_reference_fails_without_value(tmp_path, monkeypatch):
    _write(tmp_path, monkeypatch, "links:\n  deepgram:\n    options:\n      DEEPGRAM_KEY: ${TEST_UNSET_KEY}\n")
    monkeypatch.delenv("TEST_UNSET_KEY", raising=False)

    with pytest.raises(KeyError, match="TEST_UNSET_KEY"):
        config.get_config()


def test_dollar_text_and_lists_are_left_alone(tmp_path, monkeypatch):
    _write(
        tmp_path,
        monkeypatch,
        "links:\n  summarize:\n    options:\n      prompt: 'Owes $50, see ${NOT_A_WHOLE_VALUE} text'\n"
        "chains:\n  c:\n    storages:\n    - postgres\n",
    )
    monkeypatch.delenv("NOT_A_WHOLE_VALUE", raising=False)

    loaded = config.get_config()
    assert loaded["links"]["summarize"]["options"]["prompt"] == "Owes $50, see ${NOT_A_WHOLE_VALUE} text"
    assert loaded["chains"]["c"]["storages"] == ["postgres"]
