"""Scheduled events and their total order."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum

from dslab.core.types import NodeId, VTime


class EventKind(IntEnum):
    DELIVER = 1  # network -> node
    TIMER = 2  # node-local timer
    FAULT = 3  # primitive fault action with concrete targets
    CONTROL = 4  # higher-layer callbacks: targeted faults, nemesis, workload


class EventState(IntEnum):
    PENDING = 0
    CANCELLED = 1
    FIRED = 2


@dataclass(slots=True, eq=False)
class ScheduledEvent:
    """An entry in the event queue.

    The queue orders by ``(time, tiebreak, seq)``. ``seq`` is unique, so two events never
    compare equal and ordering never depends on object identity. ``eq=False`` keeps
    identity semantics (``handle.event is ev``) for timer bookkeeping.
    """

    time: VTime
    tiebreak: int
    seq: int
    kind: EventKind
    target: NodeId | None
    payload: object
    state: EventState = EventState.PENDING

    @property
    def key(self) -> tuple[int, int, int]:
        return (self.time, self.tiebreak, self.seq)

    def __canonical__(self) -> object:
        return ("Event", self.time, self.tiebreak, self.seq, int(self.kind), self.target,
                self.payload)
