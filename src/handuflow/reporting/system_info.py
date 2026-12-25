"""What the load report says about the machine and the Spark session.

Only named facts are read, never the whole Spark configuration or the environment: those
can hold credentials.
"""

from __future__ import annotations

import platform
from collections.abc import Callable
from importlib.metadata import PackageNotFoundError, version
from typing import Any

from .compatibility import COMPONENTS, NOT_VERIFIED

_SPARK_SETTINGS = (
    ("spark.sql.session.timeZone", "Session time zone"),
    ("spark.sql.shuffle.partitions", "Shuffle partitions"),
    ("spark.sql.ansi.enabled", "ANSI SQL mode"),
    ("spark.sql.extensions", "SQL extensions"),
    ("spark.sql.catalogImplementation", "Catalog"),
    ("spark.driver.memory", "Driver memory"),
    ("spark.executor.memory", "Executor memory"),
)


def system_information(spark: Any, handuflow_version: str) -> dict[str, Any]:
    """Return the component versions and session facts; a fact that cannot be read is None."""

    installed = {
        "python": platform.python_version(),
        "spark": _attempt(lambda: str(spark.version)),
        "delta": _package("delta-spark"),
        "java": _attempt(lambda: str(spark._jvm.java.lang.System.getProperty("java.version"))),
        "pyyaml": _package("PyYAML"),
    }
    session = [
        {"name": "Spark master", "value": _attempt(lambda: str(spark.sparkContext.master))},
        {
            "name": "Application id",
            "value": _attempt(lambda: str(spark.sparkContext.applicationId)),
        },
        {
            "name": "Default parallelism",
            "value": _attempt(lambda: str(spark.sparkContext.defaultParallelism)),
        },
        *({"name": label, "value": _setting(spark, key)} for key, label in _SPARK_SETTINGS),
    ]
    return {
        "handuflow_version": handuflow_version,
        "operating_system": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "components": [
            {
                "name": component.name,
                "purpose": component.purpose,
                "installed": installed[component.key],
                "accepted": component.accepted,
                "tested": component.tested,
                "status": component.status(installed[component.key]),
            }
            for component in COMPONENTS
        ],
        "not_verified": list(NOT_VERIFIED),
        "session": [fact for fact in session if fact["value"] is not None],
    }


def _setting(spark: Any, key: str) -> str | None:
    value = _attempt(lambda: spark.conf.get(key, None))
    return None if value is None else str(value)


def _attempt(read: Callable[[], str | None]) -> str | None:
    try:
        return read()
    except Exception:  # noqa: BLE001 - e.g. no JVM access under Spark Connect
        return None


def _package(name: str) -> str | None:
    try:
        return version(name)
    except PackageNotFoundError:
        return None
