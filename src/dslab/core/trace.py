"""Trace records: the factual output of a simulation, step by step."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import StrEnum

from dslab.core.codec import canonical
from dslab.core.types import NodeId, StepIndex, VTime


class RecordKind(StrEnum):
    # network
    SEND = "send"
    DELIVER = "deliver"
    DROP = "drop"
    DUPLICATE = "duplicate"
    # node-local
    TIMER = "timer"
    PERSIST = "persist"
    ANNOTATE = "annotate"
    # node lifecycle
    NODE_START = "node_start"
    RESTART = "restart"
    CRASH = "crash"
    CRASH_POINT_ARMED = "crash_point_armed"
    # topology / environment
    PARTITION = "partition"
    HEAL = "heal"
    LINK_POLICY = "link_policy"
    CLOCK_DRIFT = "clock_drift"
    # higher layers
    NOTE = "note"


@dataclass(frozen=True, slots=True)
class TraceRecord:
    step: StepIndex
    time: VTime
    kind: RecordKind
    node: NodeId | None
    fields: tuple[tuple[str, object], ...]

    def get(self, key: str, default: object = None) -> object:
        for k, v in self.fields:
            if k == key:
                return v
        return default

    def as_dict(self) -> dict[str, object]:
        return dict(self.fields)


class TraceHasher:
    """Rolling BLAKE2b over the canonical encoding of every record.

    Two runs are identical iff their trace hashes are identical (up to hash collisions).
    """

    __slots__ = ("_count", "_h")

    def __init__(self) -> None:
        self._h = hashlib.blake2b(digest_size=16, person=b"dslab-trace")
        self._count = 0

    def update(self, record: TraceRecord) -> None:
        self._h.update(canonical(record))
        self._count += 1

    @property
    def count(self) -> int:
        return self._count

    def hexdigest(self) -> str:
        return self._h.hexdigest()

    def __deepcopy__(self, memo: dict[int, object]) -> TraceHasher:
        # hashlib objects cannot be pickled/deep-copied; copy() clones the running state.
        clone = TraceHasher.__new__(TraceHasher)
        clone._h = self._h.copy()
        clone._count = self._count
        return clone

    def __canonical__(self) -> object:
        return ("TraceHasher", self._count, self._h.hexdigest())
