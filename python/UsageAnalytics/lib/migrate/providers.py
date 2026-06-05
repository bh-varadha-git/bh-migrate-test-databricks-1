"""Generated lib/migrate providers for v3 production emit."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml


class MigrationConfig:
    def __init__(self, paths: dict[str, str], secrets: dict, widgets: dict, platform: str):
        self._paths = paths
        self.secrets = SecretsProvider(secrets)
        self.widgets = WidgetProvider(widgets)
        self.display = DisplayAdapter()
        self.platform = platform

    @classmethod
    def load(cls, config_path: str | None = None) -> "MigrationConfig":
        path = Path(config_path or os.environ.get("MIGRATE_CONFIG", "config/migration.yml"))
        platform = os.environ.get("MIGRATE_PLATFORM", "local")
        data = yaml.safe_load(path.read_text()) if path.exists() else {}
        env_map = (data.get("environments") or {}).get(platform, {})
        return cls(env_map, data.get("secrets") or {}, data.get("widgets") or {}, platform)

    def path(self, key: str) -> str:
        if key not in self._paths:
            raise KeyError(f"Path key not resolved: {key} (platform={self.platform})")
        return self._paths[key]


class SecretsProvider:
    def __init__(self, bindings: dict):
        self._bindings = bindings

    def get(self, key: str) -> str:
        env_key = key.upper().replace(".", "_").replace("-", "_")
        if env_key in os.environ:
            return os.environ[env_key]
        raise KeyError(f"Secret not found: {key} (env: {env_key})")


class WidgetProvider:
    def __init__(self, bindings: dict):
        self._bindings = bindings

    def get(self, name: str) -> str:
        env_key = name.upper()
        if env_key in os.environ:
            return os.environ[env_key]
        binding = self._bindings.get(name) or {}
        if isinstance(binding, dict) and "default" in binding:
            return str(binding["default"])
        raise KeyError(f"Widget not found: {name}")


class DisplayAdapter:
    @staticmethod
    def show(df: Any, label: str = "") -> None:
        if label:
            print(f"[display:{label}]")
        df.show(truncate=False)
