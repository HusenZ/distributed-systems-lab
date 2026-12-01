"""Read-only view of a node's durable state, handed to a protocol when it boots."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class DiskView:
    kv: tuple[tuple[str, object], ...] = ()
    log: tuple[object, ...] = ()

    def get(self, key: str, default: object = None) -> object:
        for k, v in self.kv:
            if k == key:
                return v
        return default

    def keys(self) -> tuple[str, ...]:
        return tuple(k for k, _ in self.kv)
