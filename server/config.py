import os
import re

import settings
import yaml

_config: dict = None
_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _resolve_env(value):
    """Replace values that are exactly ${NAME} with that environment variable, so credentials stay out of the file."""
    if isinstance(value, dict):
        return {k: _resolve_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_env(v) for v in value]
    if isinstance(value, str):
        match = _ENV_REF.fullmatch(value)
        if match:
            name = match.group(1)
            if name not in os.environ:
                raise KeyError(f"Config references unset environment variable {name}")
            return os.environ[name]
    return value


def get_config() -> dict:
    """This is to keep logic of accessing config in one place"""
    global _config
    with open(settings.CONSERVER_CONFIG_FILE) as file:
        _config = _resolve_env(yaml.safe_load(file))
    return _config


class Configuration:
    @classmethod
    def get_config(cls) -> dict:
        return get_config()

    @classmethod
    def get_storages(cls) -> dict:
        config = cls.get_config()
        return config.get("storages", {})

    @classmethod
    def get_followers(cls) -> dict:
        config = cls.get_config()
        return config.get("followers", {})

    @classmethod
    def get_imports(cls) -> dict:
        config = cls.get_config()
        return config.get("imports", {})
