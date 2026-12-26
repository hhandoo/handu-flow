"""Run handu-flow's own validators without PySpark.

No rule is written here. ``SystemConfigurator`` and the rule objects of
``handuflow.platform.validation`` do the checking; this module only

1. makes them importable. ``handuflow/__init__.py`` imports the whole library and so
   needs PySpark, but the configuration and validation packages use one PySpark name,
   ``SparkSession``, and only in annotations. ``load_library`` registers the ``handuflow``
   package without running its ``__init__`` and offers that one name while the packages
   are imported. If the library ever needs more of PySpark there, the import fails
   loudly (and a test with it);
2. gives them a read-only view of the project (``ProjectProvider``) in which unsaved text
   replaces the file on disk, so a draft is checked before it is saved;
3. says which file a failed rule was looking at.
"""

from __future__ import annotations

import contextlib
import importlib
import importlib.util
import logging
import os
import sys
import types
from collections.abc import Iterator, Mapping
from dataclasses import asdict, dataclass, field, replace
from functools import cache
from pathlib import Path
from typing import Any

import yaml

PACKAGE = "handuflow"
FEED_FOLDER = "feed_configuration"
CONFIG_FILE = "config.ini"

# What only a real run, with Spark and the tables, can find out. Shown in the app.
NOT_CHECKED = (
    "Whether the source tables, catalogs and namespaces exist, and whether you may read or "
    "write them.",
    "Whether the columns you name (keys, partition columns, Z-order, WHERE, quality checks) "
    "exist in those tables, and whether the key is really unique.",
    "Whether the source has the Delta Change Data Feed enabled, which APPEND_LOAD, "
    "INCREMENTAL_CDC and SCD_TYPE_2 need.",
    "Your Spark session's catalogs. This app assumes the current catalog is spark_catalog "
    "and knows no other, so a duplicate target written through another catalog name is only "
    "found by the run.",
    "SQL: the queries of custom_check, and whether custom_selection.sql_file exists and "
    "holds one read-only query.",
    "Whether spark_timestamp_format is a valid Spark pattern that fits the data.",
    "The data itself: quality check results, empty partition values, casts of enforce_schema.",
    "Whether another run holds the lease of a target table.",
)


class EngineError(Exception):
    """The handu-flow library cannot be used."""


@dataclass(frozen=True)
class Library:
    """The parts of handu-flow the app uses."""

    version: str
    location: str
    system_configurator: Any
    validations: tuple[Any, ...]
    feed_rule: Any
    validation_error: Any
    validation_errors: Any
    handuflow_error: Any
    storage_path: Any
    feed_file_contents: Any
    local_provider: Any
    load_feed_yaml: Any
    options: Mapping[str, list[str]]
    known_keys: Mapping[str, frozenset[str]]


@contextlib.contextmanager
def _pyspark_name_only() -> Iterator[None]:
    """Offer ``pyspark.sql.SparkSession`` as an empty class while importing."""

    names = ("pyspark", "pyspark.sql")
    if any(name in sys.modules for name in names):
        yield
        return
    package, sql = (types.ModuleType(name) for name in names)
    sql.SparkSession = type("SparkSession", (), {})  # type: ignore[attr-defined]
    package.sql = sql  # type: ignore[attr-defined]
    sys.modules.update({"pyspark": package, "pyspark.sql": sql})
    try:
        yield
    finally:
        for name in names:
            sys.modules.pop(name, None)


def _version() -> str:
    try:
        return str(importlib.import_module(f"{PACKAGE}._version").__version__)
    except ImportError:
        from importlib.metadata import PackageNotFoundError, version

        try:
            return version("handu-flow")
        except PackageNotFoundError:
            return "unknown"


@cache
def load_library() -> Library:
    """Import handu-flow's configuration and validation packages (once)."""

    if PACKAGE not in sys.modules:
        spec = importlib.util.find_spec(PACKAGE)
        if spec is None or not spec.submodule_search_locations:
            raise EngineError("The handu-flow library is not installed with this app.")
        package = types.ModuleType(PACKAGE)
        package.__spec__ = spec
        package.__path__ = list(spec.submodule_search_locations)
        sys.modules[PACKAGE] = package

    def load(name: str) -> Any:
        return importlib.import_module(f"{PACKAGE}.platform.{name}")

    try:
        with _pyspark_name_only():
            configurator = load("configurator")
            rules = load("validation.validations")
        common = load("validation.validations._common")
        load_rule = load("validation.validations.enforce_load_details")
        specs_rule = load("validation.validations.enforce_feed_specs")
        quality_rule = load("validation.validations.enforce_data_quality_checks")
        master_rule = load("validation.validations.enforce_master_config")
        lease = load("configurator.dataclasses.load_lease")
        orchestration = load("configurator.dataclasses.orchestration")
        outbound = load("configurator.dataclasses.outbound")
        restore = load("configurator.dataclasses.restore")
    except (ImportError, AttributeError) as exc:
        raise EngineError(f"This handu-flow version cannot be used by the app: {exc}") from exc

    # Every rule parses every feed file again; the text and the parser are the same, so
    # the result is too. Remembering it makes checking a large project several times faster.
    common.load_feed_yaml = _remember(common.load_feed_yaml)

    return Library(
        version=_version(),
        location=str(sys.modules[PACKAGE].__path__[0]),
        system_configurator=configurator.SystemConfigurator,
        validations=tuple(rules.VALIDATIONS),
        feed_rule=common.FeedConfigurationValidation,
        validation_error=load("exceptions.domains.validation").ValidationError,
        validation_errors=load("exceptions.errors.validation").ValidationErrors,
        handuflow_error=load("exceptions").HanduflowError,
        storage_path=load("storage").StoragePath,
        feed_file_contents=load("configurator.feed_files").FeedFileContents,
        local_provider=load("storage.providers.local").LocalStorageProvider,
        load_feed_yaml=common.load_feed_yaml,
        options={
            "load_types": sorted(load_rule.LOAD_TYPES),
            "change_feed_load_types": sorted(load_rule.CHANGE_FEED_LOAD_TYPES),
            "run_types": sorted(quality_rule.VALID_RUN_TYPES, reverse=True),
            "check_names": sorted(quality_rule.VALID_CHECK_NAMES),
            "schema_types": sorted(specs_rule.VALID_SCHEMA_TYPES),
            "logging_types": sorted(master_rule.LOGGING_TYPE_OPTIONS, reverse=True),
        },
        known_keys={
            "": common.FEED_KEYS,
            "feed_meta": common.FEED_META_KEYS,
            "load_details": common.LOAD_DETAILS_KEYS,
            "source": common.ADDRESS_KEYS,
            "target": common.ADDRESS_KEYS,
            "feed_specs": common.FEED_SPECS_KEYS,
            "feed_specs.optimize_command": common.OPTIMIZE_COMMAND_KEYS,
            "feed_specs.custom_selection": common.CUSTOM_SELECTION_KEYS,
            "LOAD_LEASE": frozenset(lease.LOAD_LEASE_KEYS),
            "ORCHESTRATION": frozenset(orchestration.ORCHESTRATION_KEYS),
            "OUTBOUND": frozenset(outbound.OUTBOUND_KEYS),
            "RESTORE": frozenset(restore.RESTORE_KEYS),
            "STAGING_LAYER": frozenset(master_rule.STAGING_LAYER_KEYS),
        },
    )


def _remember(parse: Any, limit: int = 1024) -> Any:
    """``parse`` with a memory. Its callers only read the result, so they can share it."""

    known: dict[str, tuple[object, Exception | None]] = {}

    def load_feed_yaml(content: str) -> object:
        if content not in known:
            if len(known) >= limit:
                known.clear()
            try:
                known[content] = (parse(content), None)
            except (yaml.YAMLError, RecursionError) as exc:
                known[content] = (None, exc.with_traceback(None))
        result, error = known[content]
        if error is not None:
            raise error
        return result

    return load_feed_yaml


def is_inside(root: Path, path: Path) -> bool:
    """Whether ``path``, with every link followed, is ``root`` or below it."""

    try:
        return path.resolve().is_relative_to(root)
    except (OSError, RuntimeError, ValueError):
        return False


def closed_link(entry: os.DirEntry[str]) -> bool:
    """Whether ``entry`` is a link this system cannot follow.

    Windows shows a Linux link under ``\\\\wsl.localhost`` as a file that cannot be opened
    and is neither a symlink nor a junction to Python.
    """

    if entry.is_symlink() or entry.is_junction():
        return False
    try:
        tag = getattr(entry.stat(follow_symlinks=False), "st_reparse_tag", 0)
    except OSError:
        return True
    return bool(tag) and not os.path.exists(entry.path)


def _make_provider(library: Library, root: Path, overlay: Mapping[str, bytes]) -> Any:
    """A read-only storage provider for ``root`` with ``overlay`` (relative path -> bytes).

    Paths are written with ``/`` on every system, as they are where handu-flow runs.
    Writes and deletes do nothing: configuring a run purges old log folders, and this app
    must not. Links that lead out of the folder, or that this system cannot follow, are
    skipped and listed in ``skipped``.
    """

    base = root.as_posix().rstrip("/")
    files = {f"{base}/{name}": data for name, data in overlay.items()}
    folders = {
        parent.as_posix()
        for name in files
        for parent in Path(name).parents
        if parent.as_posix().startswith(f"{base}/")
    }
    storage_path = library.storage_path

    class ProjectProvider(library.local_provider):  # type: ignore[name-defined]
        def __init__(self) -> None:
            self.skipped: set[str] = set()
            self._allowed: dict[str, bool] = {}

        @property
        def name(self) -> str:
            return "read-only project"

        def _ok(self, uri: str) -> bool:
            if uri not in self._allowed:
                self._allowed[uri] = is_inside(root, Path(uri))
            return self._allowed[uri]

        def exists(self, path: Any, **kwargs: Any) -> bool:
            return self.is_file(path) or self.is_directory(path)

        def is_file(self, path: Any, **kwargs: Any) -> bool:
            return path.uri in files or (self._ok(path.uri) and Path(path.uri).is_file())

        def is_directory(self, path: Any, **kwargs: Any) -> bool:
            if path.uri in files:
                return False
            return path.uri in folders or (self._ok(path.uri) and Path(path.uri).is_dir())

        def read(self, path: Any, **kwargs: Any) -> bytes:
            if path.uri in files:
                return files[path.uri]
            if not self._ok(path.uri):
                raise PermissionError(f"{path.uri} is outside the opened folder")
            return Path(path.uri).read_bytes()

        def list(self, path: Any, **kwargs: Any) -> Any:
            parent = path.uri.rstrip("/")
            names: set[str] = set()
            # As a real run: a file where a folder is expected is an error, not empty.
            if self._ok(parent) and (parent not in folders or Path(parent).is_dir()):
                with os.scandir(parent) as entries:
                    for entry in entries:
                        uri = f"{parent}/{entry.name}"
                        linked = entry.is_symlink() or entry.is_junction()
                        if closed_link(entry) or (linked and not is_inside(root, Path(uri))):
                            self.skipped.add(uri[len(base) + 1 :])
                            continue
                        self._allowed[uri] = True
                        names.add(entry.name)
            for known in (*files, *folders):
                head, _, tail = known.rpartition("/")
                if head == parent:
                    names.add(tail)
            return [storage_path(f"{parent}/{name}") for name in sorted(names)]

        def read_all_files_by_extension_recursively(
            self, path: Any, extension: str, **kwargs: Any
        ) -> Any:
            suffix = f".{extension.lower().lstrip('.')}"
            found: list[Any] = []
            visited: set[object] = set()
            pending = [path] if self.is_directory(path) else []
            while pending:
                folder = pending.pop()
                real = Path(folder.uri).resolve()
                if real in visited:
                    continue
                visited.add(real)
                # Last name first, as handu-flow does: a folder that is also linked under
                # another name is then found under the same one of its names.
                for child in reversed(self.list(folder)):
                    if self.is_directory(child):
                        pending.append(child)
                    elif child.uri.lower().endswith(suffix):
                        found.append(child)
            return found

        def _nothing(self, *args: Any, **kwargs: Any) -> None:
            return None

        create_directory = delete = move = copy = append = write_safe = _write = _nothing

    return ProjectProvider()


@dataclass(frozen=True)
class Problem:
    """One failed rule: the library's code and message, and where it was looking."""

    code: str
    message: str
    rule: str
    file: str | None = None
    detail: str = ""


@dataclass
class Report:
    """What handu-flow's validation says about a project."""

    problems: list[Problem] = field(default_factory=list)
    # config.ini could not be used at all, so (as in a run) no feed was checked.
    stopped_at_config: bool = False
    feeds: list[str] = field(default_factory=list)
    skipped_links: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        complete = not self.skipped_links and not self.stopped_at_config
        return asdict(self) | {"complete": complete, "ok": complete and not self.problems}


class _Warnings(logging.Handler):
    """Keeps what the rules log: the text names the file, the message often does not."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def validate(root: Path, overlay: Mapping[str, bytes] | None = None) -> Report:
    """Validate the project at ``root`` with ``overlay`` in place of the files on disk."""

    library = load_library()
    provider = _make_provider(library, root, overlay or {})
    base = root.as_posix().rstrip("/")
    report = Report()

    configurator = library.system_configurator(base, None)
    configurator.set_storage_provider(provider)
    try:
        context = configurator.configure()
    except library.handuflow_error as exc:
        report.stopped_at_config = True
        report.problems.append(
            Problem(exc.code, exc.message, "configuration", CONFIG_FILE, _cause(exc))
        )
        return report

    # The run's logger writes to the project's log folder and to stdout; replace both.
    logger = context.logging.logger
    warnings = _Warnings()
    logger.handlers[:] = [warnings]
    logger.setLevel(logging.WARNING)
    named = logging.getLogger(context.default.system_name)
    if named is not logging.getLogger():
        named.handlers.clear()

    last_read: list[str] = []

    class Contents(library.feed_file_contents):  # type: ignore[name-defined]
        __slots__ = ()

        def read(self, provider: Any, path: Any) -> bytes:
            last_read[:] = [path.uri]
            return super().read(provider, path)

    def run(rule: Any, run_context: Any) -> Problem | None:
        warnings.records.clear()
        last_read.clear()
        try:
            rule.validate(run_context)
        except library.validation_error as exc:
            error = exc
        except library.handuflow_error as exc:
            return Problem(exc.code, exc.message, rule.name, None, _cause(exc))
        except Exception as exc:
            error = library.validation_error(
                library.validation_errors.VALIDATION_UNKNOWN, cause=exc
            )
        else:
            return None
        file, detail = _where(warnings.records, base)
        if file is None and last_read:
            file = last_read[0][len(base) + 1 :]
        message = error.message.replace(f"{base}/", "")
        return Problem(error.code, message, rule.name, file, detail or _cause(error))

    context = replace(context, feed_file_contents=Contents())
    report.feeds = [path.uri[len(base) + 1 :] for path in context.list_of_feed_ymls]
    unknown_feed = library.validation_errors.FEED_META_DEPENDS_ON_UNKNOWN.code

    for rule in library.validations:
        problem = run(rule, context)
        if problem is None:
            continue
        report.problems.append(problem)
        if not isinstance(rule, library.feed_rule):
            continue
        # A rule stops at its first bad file. Run it on each file alone to show the
        # others too. Alone, a feed cannot see the feeds it depends on, so for that error
        # the file goes first in the whole list instead.
        everything = tuple(context.list_of_feed_ymls)
        for path in everything:
            other = run(rule, replace(context, list_of_feed_ymls=(path,)))
            if other is not None and other.code == unknown_feed:
                rest = tuple(item for item in everything if item is not path)
                other = run(rule, replace(context, list_of_feed_ymls=(path, *rest)))
                if other is not None and other.file != path.uri[len(base) + 1 :]:
                    continue
            if other is None:
                continue
            if all(
                (p.rule, p.file, p.code) != (other.rule, other.file, other.code)
                for p in report.problems
            ):
                report.problems.append(other)

    report.skipped_links = sorted(provider.skipped)
    return report


def _where(records: list[logging.LogRecord], base: str) -> tuple[str | None, str]:
    """The project path named last by the rule's own warning, and that warning's text."""

    for record in reversed(records):
        args = record.args if isinstance(record.args, tuple) else ()
        for arg in reversed(args):
            if isinstance(arg, str) and arg.startswith(f"{base}/"):
                text = record.getMessage().replace(f"{base}/", "")
                return arg[len(base) + 1 :], text
    return None, ""


def _cause(exc: Any) -> str:
    """The part of a HanduflowError's context that helps the reader."""

    context = exc.context
    parts = [str(context[key]) for key in ("section", "key", "parameter") if context.get(key)]
    text = " ".join(parts)
    if context.get("reason"):
        text = f"{text}: {context['reason']}" if text else str(context["reason"])
    if exc.cause is not None:
        if isinstance(exc.cause, KeyError):
            cause = f"section or key {exc.cause} is missing"
        else:
            cause = f"{type(exc.cause).__name__}: {exc.cause}"
        text = f"{text} ({cause})" if text else cause
    return text
