"""Collected declarations produced by Python code or the configuration DSL."""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from queueclient.errors import ConfigError, ValidationError
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, ProducerSpec, QueueSpec


@dataclass
class EngineOptions:
    """Process-local storage settings. They are not stored in the journal."""

    fsync: bool = True
    snapshot_every: int = 64
    lock_timeout_s: float = 30.0

    def __post_init__(self) -> None:
        if not isinstance(self.fsync, bool):
            raise ValidationError("fsync must be a boolean")
        if (
            isinstance(self.snapshot_every, bool)
            or not isinstance(self.snapshot_every, int)
            or self.snapshot_every < 1
            or self.snapshot_every > 1_000_000
        ):
            raise ValidationError("snapshot_every must be a positive integer")
        if (
            isinstance(self.lock_timeout_s, bool)
            or not isinstance(self.lock_timeout_s, (int, float))
            or self.lock_timeout_s <= 0
            or self.lock_timeout_s > 3600
        ):
            raise ValidationError("lock_timeout_s is out of range")
        self.lock_timeout_s = float(self.lock_timeout_s)


_SETTING_TYPES = {
    "fsync": bool,
    "snapshot_every": int,
    "lock_timeout_s": (int, float),
}


@dataclass
class Program:
    """Queues, exchanges, bindings, groups, and producer defaults."""

    queues: list[QueueSpec] = field(default_factory=list)
    exchanges: list[ExchangeSpec] = field(default_factory=list)
    bindings: list[BindingSpec] = field(default_factory=list)
    groups: list[GroupSpec] = field(default_factory=list)
    producers: list[ProducerSpec] = field(default_factory=list)
    settings: dict[str, object] = field(default_factory=dict)

    def validate(self) -> None:
        self._unique("queue", [item.name for item in self.queues])
        self._unique("exchange", [item.name for item in self.exchanges])
        self._unique("producer", [item.name for item in self.producers])
        group_keys = [(item.queue, item.name) for item in self.groups]
        if len(group_keys) != len(set(group_keys)):
            raise ConfigError("duplicate consumer group")
        binding_keys = [item.identity() for item in self.bindings]
        if len(binding_keys) != len(set(binding_keys)):
            raise ConfigError("duplicate binding")
        for name, value in self.settings.items():
            if name not in _SETTING_TYPES:
                raise ConfigError(f"unknown setting: {name}")
            expected = _SETTING_TYPES[name]
            if not isinstance(value, expected) or isinstance(value, bool) and expected is int:
                raise ConfigError(f"setting {name} has the wrong type")
        # Constructing EngineOptions checks ranges.
        self.apply_settings(EngineOptions())
        names = {item.name for item in self.queues}
        graph = {item.name: item.dead_letter for item in self.queues}
        find_dead_letter_issues(graph, require_targets=False, known=names)

    def apply_settings(self, options: EngineOptions) -> EngineOptions:
        """Return options with this program's settings applied."""
        values = {
            "fsync": options.fsync,
            "snapshot_every": options.snapshot_every,
            "lock_timeout_s": options.lock_timeout_s,
        }
        values.update(self.settings)
        return EngineOptions(**values)  # type: ignore[arg-type]

    def producer(self, name: str | None = None) -> ProducerSpec | None:
        if not self.producers:
            return None
        if name is None:
            return self.producers[0]
        for item in self.producers:
            if item.name == name:
                return item
        raise ConfigError(f"producer not found: {name}")

    @staticmethod
    def _unique(kind: str, names: list[str]) -> None:
        if len(names) != len(set(names)):
            raise ConfigError(f"duplicate {kind}")


def find_dead_letter_issues(
    graph: dict[str, str],
    *,
    require_targets: bool,
    known: set[str] | None = None,
) -> None:
    """Raise `ConfigError` when dead-letter links are missing or cyclic.

    `graph` maps a queue name to its dead-letter target, or to `""` when the
    queue has no dead-letter target. When `require_targets` is false, a target
    that is outside `known` is allowed so a script can refer to a queue that
    already exists in the engine.
    """
    known = graph.keys() if known is None else known
    for start, target in graph.items():
        if target and require_targets and target not in known and target not in graph:
            raise ConfigError(f"dead letter queue not found: {target}")
        seen: set[str] = set()
        current = start
        while current:
            nxt = graph.get(current, "")
            if not nxt:
                break
            if require_targets and nxt not in graph and nxt not in known:
                raise ConfigError(f"dead letter queue not found: {nxt}")
            if nxt not in graph:
                break
            if nxt in seen:
                raise ConfigError("dead letter cycle")
            seen.add(nxt)
            current = nxt
            if len(seen) > len(graph) + 1:
                raise ConfigError("dead letter cycle")


def merge_options(
    program: Program,
    *,
    fsync: bool | None,
    snapshot_every: int | None,
    lock_timeout_s: float | None,
) -> EngineOptions:
    """Apply DSL settings, then explicit keyword overrides."""
    options = program.apply_settings(EngineOptions())
    if fsync is not None:
        options = replace(options, fsync=fsync)
    if snapshot_every is not None:
        options = replace(options, snapshot_every=snapshot_every)
    if lock_timeout_s is not None:
        options = replace(options, lock_timeout_s=lock_timeout_s)
    return options
