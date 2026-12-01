"""The discrete-event simulation engine.

The engine is protocol-agnostic: higher layers register one handler per ``EventKind``.
It never sleeps and never reads the wall clock. "Speed" is not an engine concept; a pacer
in the runtime layer decides how fast to call ``run_until``.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from dslab.core.events import EventKind, ScheduledEvent
from dslab.core.queue import EventQueue
from dslab.core.rng import Rng
from dslab.core.trace import RecordKind, TraceHasher, TraceRecord
from dslab.core.types import NodeId, StepIndex, VTime


class SchedulingError(Exception):
    """Raised when an event would be scheduled in the past or the clock moved backwards."""


class TiePolicy(StrEnum):
    FIFO = "fifo"  # simultaneous events run in scheduling order
    PERTURB = "perturb"  # simultaneous events run in a seeded-random order


class StopReason(StrEnum):
    TIME_REACHED = "time_reached"
    MAX_STEPS = "max_steps"
    PREDICATE = "predicate"


@dataclass(frozen=True, slots=True)
class StepRecord:
    index: StepIndex
    time: VTime
    kind: EventKind
    target: NodeId | None
    records: tuple[TraceRecord, ...]


@dataclass(frozen=True, slots=True)
class RunResult:
    reason: StopReason
    steps: int
    now: VTime


class Observer(Protocol):
    """Read-only consumer of steps. Must not schedule events or draw random numbers."""

    def on_step(self, step: StepRecord) -> None: ...


type Handler = Callable[[ScheduledEvent], None]
type StopCondition = Callable[[], bool]


class Engine:
    __slots__ = (
        "_buffer",
        "_handlers",
        "_hasher",
        "_in_step",
        "_now",
        "_observers",
        "_queue",
        "_seq",
        "_step_index",
        "_tie_policy",
        "_tiebreak_rng",
    )

    def __init__(
        self,
        *,
        tie_policy: TiePolicy = TiePolicy.FIFO,
        tiebreak_rng: Rng | None = None,
        hash_trace: bool = True,
    ) -> None:
        if tie_policy is TiePolicy.PERTURB and tiebreak_rng is None:
            raise ValueError("PERTURB tie policy needs a tiebreak RNG stream")
        self._now: VTime = 0
        self._step_index: StepIndex = 0
        self._seq = 0
        self._queue = EventQueue()
        self._handlers: dict[EventKind, Handler] = {}
        self._observers: list[Observer] = []
        self._tie_policy = tie_policy
        self._tiebreak_rng = tiebreak_rng
        self._hasher: TraceHasher | None = TraceHasher() if hash_trace else None
        self._in_step = False
        self._buffer: list[TraceRecord] = []

    # ------------------------------------------------------------------ inspection
    @property
    def now(self) -> VTime:
        return self._now

    def current_time(self) -> VTime:
        """Bound-method form of ``now`` (deep-copies correctly with the engine)."""
        return self._now

    @property
    def step_index(self) -> StepIndex:
        return self._step_index

    @property
    def seq_counter(self) -> int:
        return self._seq

    @property
    def in_step(self) -> bool:
        return self._in_step

    @property
    def tie_policy(self) -> TiePolicy:
        return self._tie_policy

    @property
    def trace_hash(self) -> str | None:
        return self._hasher.hexdigest() if self._hasher else None

    @property
    def records_hashed(self) -> int:
        return self._hasher.count if self._hasher else 0

    def pending_count(self) -> int:
        return len(self._queue)

    def pending_events(self) -> list[ScheduledEvent]:
        return self._queue.pending()

    def peek_time(self) -> VTime | None:
        return self._queue.peek_time()

    # ------------------------------------------------------------------ wiring
    def register_handler(self, kind: EventKind, handler: Handler) -> None:
        if kind in self._handlers:
            raise ValueError(f"handler for {kind.name} already registered")
        self._handlers[kind] = handler

    def add_observer(self, observer: Observer) -> None:
        self._observers.append(observer)

    # ------------------------------------------------------------------ scheduling
    def schedule(
        self, at: VTime, kind: EventKind, target: NodeId | None, payload: object
    ) -> ScheduledEvent:
        if at < self._now:
            raise SchedulingError(f"cannot schedule at {at} before now={self._now}")
        if kind not in self._handlers:
            raise SchedulingError(f"no handler registered for {kind.name}")
        tiebreak = 0
        if self._tie_policy is TiePolicy.PERTURB:
            assert self._tiebreak_rng is not None
            tiebreak = self._tiebreak_rng.next_u64() >> 32
        ev = ScheduledEvent(at, tiebreak, self._seq, kind, target, payload)
        self._seq += 1
        self._queue.push(ev)
        return ev

    def cancel(self, ev: ScheduledEvent) -> bool:
        return self._queue.cancel(ev)

    def record(self, kind: RecordKind, node: NodeId | None, **fields: object) -> None:
        """Append a trace record to the current step. Only valid inside a step."""
        if not self._in_step:
            raise RuntimeError("trace records can only be produced inside a step")
        self._buffer.append(
            TraceRecord(self._step_index, self._now, kind, node, tuple(sorted(fields.items())))
        )

    # ------------------------------------------------------------------ execution
    def step(self) -> StepRecord | None:
        """Execute exactly one non-cancelled event. Returns None if the queue is empty."""
        ev = self._queue.pop()
        if ev is None:
            return None
        if ev.time < self._now:  # defensive: impossible unless the queue is corrupted
            raise SchedulingError(f"event at {ev.time} precedes now={self._now}")
        self._now = ev.time
        self._step_index += 1
        self._buffer = []
        self._in_step = True
        try:
            self._handlers[ev.kind](ev)
        finally:
            self._in_step = False
        records = tuple(self._buffer)
        self._buffer = []
        if self._hasher is not None:
            for r in records:
                self._hasher.update(r)
        step = StepRecord(self._step_index, self._now, ev.kind, ev.target, records)
        for obs in self._observers:
            obs.on_step(step)
        return step

    def run_until(
        self,
        until: VTime,
        *,
        max_steps: int | None = None,
        stop: StopCondition | None = None,
    ) -> RunResult:
        """Run every event with ``time <= until``, then set ``now = until``.

        Stops early (leaving ``now`` at the last executed event) if ``max_steps`` is hit or
        ``stop()`` returns True after a step.
        """
        if until < self._now:
            raise SchedulingError(f"run_until({until}) is before now={self._now}")
        steps = 0
        while True:
            if max_steps is not None and steps >= max_steps:
                return RunResult(StopReason.MAX_STEPS, steps, self._now)
            t = self._queue.peek_time()
            if t is None or t > until:
                self._now = until
                return RunResult(StopReason.TIME_REACHED, steps, self._now)
            self.step()
            steps += 1
            if stop is not None and stop():
                return RunResult(StopReason.PREDICATE, steps, self._now)

    def run_steps(self, n: int) -> int:
        """Execute up to ``n`` steps; returns how many ran."""
        done = 0
        while done < n and self.step() is not None:
            done += 1
        return done

    def advance_clock(self, t: VTime) -> None:
        """Move ``now`` forward to ``t`` without executing anything.

        Used by replay to apply a journaled command at exactly the same point in the event
        sequence as the live run. Refuses to skip over pending events.
        """
        if t < self._now:
            raise SchedulingError(f"cannot move clock back from {self._now} to {t}")
        pending = self._queue.peek_time()
        if pending is not None and pending < t:
            raise SchedulingError(f"advancing to {t} would skip the pending event at {pending}")
        self._now = t

    def fingerprint(self) -> object:
        """Canonical description of engine state, for state hashing."""
        return (
            "engine",
            self._now,
            self._step_index,
            self._seq,
            self._tie_policy,
            self._tiebreak_rng,
            tuple(self._queue.pending()),
            self._hasher,
        )
