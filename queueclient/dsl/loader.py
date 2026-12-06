"""Load a configuration script into a `Program`."""

from __future__ import annotations

from pathlib import Path

from queueclient.dsl.functions import Collector, build_namespace
from queueclient.dsl.sandbox import restricted_eval, restricted_exec
from queueclient.errors import ConfigError, DslError
from queueclient.program import Program


def loads(source: str) -> Program:
    """Evaluate a configuration script."""
    collector = Collector()
    restricted_exec(source, build_namespace(collector))
    return collector.build()


def load(path: str | Path) -> Program:
    """Read a configuration file and evaluate it.

    Errors name the file's base name only, so a full directory path is not
    copied into the exception text.
    """
    file_path = Path(path)
    try:
        source = file_path.read_text(encoding="utf-8")
    except OSError:
        raise ConfigError(f"cannot read configuration file {file_path.name}") from None
    except UnicodeError:
        raise DslError(f"configuration file {file_path.name} is not utf-8 text") from None
    return loads(source)


def evaluate(expression: str, **names: object) -> object:
    """Evaluate one configuration expression, such as `hours(2) + minutes(5)`."""
    collector = Collector()
    namespace = build_namespace(collector)
    namespace.update(names)
    return restricted_eval(expression, namespace)
