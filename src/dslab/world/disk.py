"""A node's durable storage. Survives crashes; lives in memory as part of world state.

This is NOT SQLite. SQLite stores experiment records; a simulated node never touches it.
Writes are synchronous and durable when applied (no fsync model yet; see roadmap).
"""

from __future__ import annotations

from dslab.core.storage import DiskView


class SimulatedDisk:
    __slots__ = ("_kv", "_log", "ops")

    def __init__(self) -> None:
        self._kv: dict[str, object] = {}
        self._log: list[object] = []
        self.ops = 0

    def put(self, key: str, value: object) -> None:
        self._kv[key] = value
        self.ops += 1

    def get(self, key: str, default: object = None) -> object:
        return self._kv.get(key, default)

    def log_append(self, records: tuple[object, ...]) -> int:
        """Append records; returns the 1-based index of the first appended record."""
        first = len(self._log) + 1
        self._log.extend(records)
        self.ops += 1
        return first

    def log_truncate(self, from_index: int) -> int:
        """Delete records with index >= from_index; returns how many were removed."""
        if from_index < 1:
            raise ValueError("log indices start at 1")
        removed = max(0, len(self._log) - (from_index - 1))
        del self._log[from_index - 1 :]
        self.ops += 1
        return removed

    @property
    def log_length(self) -> int:
        return len(self._log)

    def view(self) -> DiskView:
        return DiskView(tuple(sorted(self._kv.items())), tuple(self._log))

    def fingerprint(self) -> object:
        return ("disk", tuple(sorted(self._kv.items())), tuple(self._log), self.ops)
