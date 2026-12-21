"""Fixtures for the stage 1 (configure) contract tests of SystemConfigurator.

Each test builds its own handu-flow directory under ``tmp_path``, gets a unique
logger name, and sees a frozen clock, so tests never share state or depend on
the date they run on.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import datetime, tzinfo
from pathlib import Path
from typing import Any

import pytest

import handuflow.platform.configurator.configurator as configurator_module
from handuflow.platform.configurator import ConfigurationContext, SystemConfigurator
from handuflow.platform.storage import StoragePath
from handuflow.platform.storage.base import StoragePathList, StorageProvider

# The configurator's clock is frozen at this moment in every test (see frozen_clock).
TODAY = ("2026", "12", "20")

# Loggers whose names start with this prefix are removed after each test.
LOGGER_PREFIX = "HFTest"

MINIMAL_FEED = "feed_meta:\n  unique_identifier: sample_feed\n"

Sections = dict[str, dict[str, str]]
Drop = Iterable[tuple[str, str | None]]


class _FrozenDatetime(datetime):
    """datetime whose now() always returns 2026-12-20 09:30:00."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> _FrozenDatetime:
        return cls(2026, 12, 20, 9, 30, 0, tzinfo=tz)


def _default_sections(system_name: str) -> Sections:
    """Return a complete, valid config.ini as nested dictionaries."""

    return {
        "DEFAULT": {
            "system_name": system_name,
            "environment": "local",
        },
        "STAGING_LAYER": {
            "catalog": "spark_catalog",
            "namespace_comma_separated": "staging",
            "table_prefix": "t_stg__",
            "table_suffix": "__DO_NOT_DELETE",
            "format": "delta",
        },
        "LOGGING": {
            "type": "standard",
            "log_format": "%(levelname)s|%(name)s|%(message)s",
            "log_directory_name": "logs",
            "log_file_name": "hf_log",
            "backup_count": "5",
            "max_bytes": "1048576",
            "default_log_level": "10",
            "log_retention_days": "7",
        },
    }


def _build_sections(
    system_name: str,
    overrides: Mapping[str, Mapping[str, str]] | None,
    drop: Drop,
) -> Sections:
    """Apply overrides, then remove keys; a key of None removes the whole section."""

    sections = _default_sections(system_name)

    for section, values in (overrides or {}).items():
        sections.setdefault(section, {}).update(values)

    for section, key in drop:
        if key is None:
            sections.pop(section, None)
        else:
            sections[section].pop(key, None)

    return sections


def _render(sections: Sections) -> str:
    blocks = [
        "\n".join([f"[{section}]", *(f"{key}={value}" for key, value in values.items())])
        for section, values in sections.items()
    ]
    return "\n\n".join(blocks) + "\n"


class RecordingMemoryProvider(StorageProvider):
    """In-memory storage provider that records every path it is asked to touch.

    Paths are plain URIs such as ``mem://hf/config.ini``, the way a cloud
    provider (s3://, abfss://, dbfs:/) would receive them.
    """

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.directories: set[str] = set()
        self.touched: list[str] = []

    @property
    def name(self) -> str:
        return "memory"

    def add_file(self, uri: str, content: str | bytes) -> None:
        self.files[uri] = content.encode("utf-8") if isinstance(content, str) else content

    def text(self, uri: str) -> str:
        return self.files[uri].decode("utf-8")

    def _record(self, *paths: StoragePath) -> None:
        self.touched.extend(path.uri for path in paths)

    def _has_children(self, uri: str) -> bool:
        prefix = uri.rstrip("/") + "/"
        return any(key.startswith(prefix) for key in (*self.files, *self.directories))

    def exists(self, path: StoragePath, **kwargs: Any) -> bool:
        self._record(path)
        return (
            path.uri in self.files or path.uri in self.directories or self._has_children(path.uri)
        )

    def is_file(self, path: StoragePath, **kwargs: Any) -> bool:
        self._record(path)
        return path.uri in self.files

    def is_directory(self, path: StoragePath, **kwargs: Any) -> bool:
        self._record(path)
        return path.uri not in self.files and (
            path.uri in self.directories or self._has_children(path.uri)
        )

    def create_directory(self, path: StoragePath, **kwargs: Any) -> None:
        self._record(path)
        self.directories.add(path.uri)

    def delete(self, path: StoragePath, **kwargs: Any) -> None:
        self._record(path)
        prefix = path.uri.rstrip("/") + "/"
        self.files = {
            key: value
            for key, value in self.files.items()
            if key != path.uri and not key.startswith(prefix)
        }
        self.directories = {
            directory
            for directory in self.directories
            if directory != path.uri and not directory.startswith(prefix)
        }

    def move(self, source: StoragePath, destination: StoragePath, **kwargs: Any) -> None:
        self._record(source, destination)
        self.files[destination.uri] = self.files.pop(source.uri)

    def copy(self, source: StoragePath, destination: StoragePath, **kwargs: Any) -> None:
        self._record(source, destination)
        self.files[destination.uri] = self.files[source.uri]

    def list(self, path: StoragePath, **kwargs: Any) -> Iterable[StoragePath]:
        self._record(path)
        prefix = path.uri.rstrip("/") + "/"
        children = {
            prefix + key[len(prefix) :].split("/", 1)[0]
            for key in (*self.files, *self.directories)
            if key.startswith(prefix)
        }
        return [StoragePath(child) for child in sorted(children)]

    def read_all_files_by_extension_recursively(
        self,
        path: StoragePath,
        extension: str,
        **kwargs: Any,
    ) -> StoragePathList:
        self._record(path)
        prefix = path.uri.rstrip("/") + "/"
        return [
            StoragePath(key)
            for key in sorted(self.files)
            if key.startswith(prefix) and key.lower().endswith(extension.lower())
        ]

    def read(self, path: StoragePath, **kwargs: Any) -> bytes:
        self._record(path)
        if path.uri not in self.files:
            raise FileNotFoundError(path.uri)
        return self.files[path.uri]

    def create_temp_path(self, path: StoragePath) -> StoragePath:
        return StoragePath(f"mem://tmp/{uuid.uuid4().hex}")

    def _write(self, path: StoragePath, data: bytes, **kwargs: Any) -> None:
        self._record(path)
        self.files[path.uri] = data


@pytest.fixture(autouse=True)
def frozen_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the configurator's clock, so dated log folders are always 2026/12/20."""

    monkeypatch.setattr(configurator_module, "datetime", _FrozenDatetime)


@pytest.fixture(autouse=True)
def isolate_loggers() -> Iterator[None]:
    """Remove the loggers a test created, so handlers never leak between tests."""

    yield

    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]


@pytest.fixture
def new_system_name() -> Callable[[], str]:
    """Return a factory of unique, alphanumeric system names."""

    def _new() -> str:
        return f"{LOGGER_PREFIX}{uuid.uuid4().hex[:12]}"

    return _new


@pytest.fixture
def system_name(new_system_name: Callable[[], str]) -> str:
    return new_system_name()


@pytest.fixture
def fake_spark() -> Any:
    """Stand-in for a SparkSession: the configurator only stores it."""

    return object()


@pytest.fixture
def config_text(system_name: str) -> Callable[..., str]:
    """Return a factory that renders config.ini text with overrides or removals."""

    def _config_text(
        *,
        overrides: Mapping[str, Mapping[str, str]] | None = None,
        drop: Drop = (),
    ) -> str:
        return _render(_build_sections(system_name, overrides, drop))

    return _config_text


@pytest.fixture
def make_hf_dir(tmp_path: Path, config_text: Callable[..., str]) -> Callable[..., Path]:
    """Return a factory that writes a handu-flow directory under tmp_path."""

    def _make(
        *,
        overrides: Mapping[str, Mapping[str, str]] | None = None,
        drop: Drop = (),
        raw_config: str | bytes | None = None,
        with_config: bool = True,
        feeds: Iterable[str] = ("sample_feed/sample_feed.yml",),
        directory_name: str = "handuflow_dir",
    ) -> Path:
        root = tmp_path / directory_name
        root.mkdir(parents=True, exist_ok=True)

        if with_config:
            content = raw_config
            if content is None:
                content = config_text(overrides=overrides, drop=drop)
            config_file = root / "config.ini"
            if isinstance(content, bytes):
                config_file.write_bytes(content)
            else:
                config_file.write_text(content, encoding="utf-8")

        for feed in feeds:
            feed_file = root / "feed_configuration" / feed
            feed_file.parent.mkdir(parents=True, exist_ok=True)
            feed_file.write_text(MINIMAL_FEED, encoding="utf-8")

        return root

    return _make


@pytest.fixture
def configure(
    fake_spark: Any,
) -> Callable[..., tuple[SystemConfigurator, ConfigurationContext]]:
    """Return a factory that builds a SystemConfigurator and runs configure()."""

    def _configure(
        directory: Path | str,
        *,
        provider: StorageProvider | None = None,
    ) -> tuple[SystemConfigurator, ConfigurationContext]:
        configurator = SystemConfigurator(str(directory), fake_spark)
        if provider is not None:
            configurator.set_storage_provider(provider)
        context = configurator.configure()
        assert context is not None
        return configurator, context

    return _configure


@pytest.fixture
def memory_provider() -> RecordingMemoryProvider:
    return RecordingMemoryProvider()


@pytest.fixture
def standard_log_file() -> Callable[[Path, str], Path]:
    """Return the expected standard log file path for a directory and run_id."""

    def _path(hf_dir: Path, run_id: str) -> Path:
        return hf_dir.joinpath("logs", *TODAY, f"hf_log_{run_id}.log")

    return _path
