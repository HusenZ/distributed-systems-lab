"""In-memory mirror of the durable Raft log (1-based indices; index 0 means "empty")."""

from __future__ import annotations

from collections.abc import Iterable

from dslab.protocols.raft.state import LogEntry


class RaftLog:
    __slots__ = ("_entries",)

    def __init__(self, entries: Iterable[LogEntry] = ()) -> None:
        self._entries: list[LogEntry] = []
        for e in entries:
            self._check_next(e)
            self._entries.append(e)

    def _check_next(self, e: LogEntry) -> None:
        expected = len(self._entries) + 1
        if e.index != expected:
            raise ValueError(f"log entry index {e.index}, expected {expected}")
        if self._entries and e.term < self._entries[-1].term:
            raise ValueError("log terms must be non-decreasing")

    @property
    def last_index(self) -> int:
        return len(self._entries)

    @property
    def last_term(self) -> int:
        return self._entries[-1].term if self._entries else 0

    def term_at(self, index: int) -> int | None:
        """Term of the entry at ``index``; 0 for index 0; None if there is no such entry."""
        if index == 0:
            return 0
        if 1 <= index <= len(self._entries):
            return self._entries[index - 1].term
        return None

    def entry(self, index: int) -> LogEntry:
        if not 1 <= index <= len(self._entries):
            raise IndexError(index)
        return self._entries[index - 1]

    def entries_from(self, index: int) -> tuple[LogEntry, ...]:
        return tuple(self._entries[max(index, 1) - 1 :])

    def candidate_is_up_to_date(self, last_log_term: int, last_log_index: int) -> bool:
        """Raft §5.4.1: compare last terms first, then lengths."""
        if last_log_term != self.last_term:
            return last_log_term > self.last_term
        return last_log_index >= self.last_index

    def append(self, entries: Iterable[LogEntry]) -> None:
        for e in entries:
            self._check_next(e)
            self._entries.append(e)

    def truncate_from(self, index: int) -> int:
        """Remove entries with index >= ``index``; returns how many were removed."""
        if index < 1:
            raise ValueError("log indices start at 1")
        removed = max(0, len(self._entries) - (index - 1))
        del self._entries[index - 1 :]
        return removed

    def __len__(self) -> int:
        return len(self._entries)

    def __canonical__(self) -> object:
        return tuple(self._entries)
