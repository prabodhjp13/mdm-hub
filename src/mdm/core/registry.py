"""Plugin registries. Config refers to plugins by name; the engine has no domain logic."""
from __future__ import annotations

from typing import Callable

TRANSFORMS: dict[str, Callable] = {}
COMPARATORS: dict[str, Callable] = {}
MATCHERS: dict[str, Callable] = {}
SURVIVORSHIP: dict[str, Callable] = {}


def _make(table: dict[str, Callable]):
    def register(name: str):
        def deco(fn: Callable) -> Callable:
            table[name] = fn
            return fn
        return deco
    return register


register_transform = _make(TRANSFORMS)
register_comparator = _make(COMPARATORS)
register_matcher = _make(MATCHERS)
register_survivorship = _make(SURVIVORSHIP)
