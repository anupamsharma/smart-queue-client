"""Exchange routing: direct, fanout, topic, and headers."""

from __future__ import annotations

from queueclient.errors import ValidationError
from queueclient.specs import BindingSpec


def tokens(value: str) -> list[str]:
    """Split a routing key on dots. An empty key has no tokens."""
    if value == "":
        return []
    return value.split(".")


def validate_topic_pattern(pattern: str) -> None:
    """Reject topic patterns that are not built from literals, `*`, and `#`."""
    if len(pattern) > 255:
        raise ValidationError("topic pattern is too long")
    if pattern == "":
        return
    for part in pattern.split("."):
        if part in ("*", "#"):
            continue
        if part == "" or "*" in part or "#" in part:
            raise ValidationError("invalid topic pattern")
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in part):
            raise ValidationError("invalid topic pattern")


def topic_match(pattern: str, key: str) -> bool:
    """Return whether `key` matches a topic pattern.

    `*` matches one word. `#` matches zero or more words. Words are separated
    by `.`. An empty key has zero words, so `#` matches it and `*` does not.
    """
    return _match(tokens(pattern), tokens(key))


def _match(pattern: list[str], key: list[str]) -> bool:
    if not pattern:
        return not key
    head, *rest = pattern
    if head == "#":
        if not rest:
            return True
        for skip in range(len(key) + 1):
            if _match(rest, key[skip:]):
                return True
        return False
    if not key:
        return False
    if head != "*" and head != key[0]:
        return False
    return _match(rest, key[1:])


def headers_match(binding: BindingSpec, headers: dict[str, str]) -> bool:
    """Match a headers binding.

    An argument value of `""` tests that the header is present. `match="all"`
    requires every argument. `match="any"` requires one. A binding with no
    arguments matches every message.
    """
    if not binding.arguments:
        return True
    checks: list[bool] = []
    for key, expected in binding.arguments:
        if expected == "":
            checks.append(key in headers)
        else:
            checks.append(headers.get(key) == expected)
    if binding.match == "any":
        return any(checks)
    return all(checks)


def binding_matches(
    exchange_type: str,
    binding: BindingSpec,
    routing_key: str,
    headers: dict[str, str],
) -> bool:
    """Return whether one binding accepts a publish on this exchange type."""
    if exchange_type == "fanout":
        return True
    if exchange_type == "direct":
        return binding.routing_key == routing_key
    if exchange_type == "topic":
        return topic_match(binding.routing_key, routing_key)
    if exchange_type == "headers":
        return headers_match(binding, headers)
    raise ValidationError("unknown exchange type")
