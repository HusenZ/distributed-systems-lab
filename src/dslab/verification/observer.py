from __future__ import annotations

from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass

from dslab.core.engine import StepRecord
from dslab.core.trace import TraceRecord
from dslab.core.types import StepIndex, VTime


@dataclass(frozen=True, slots=True)
class Violation:
    invariant: str
    step: StepIndex
    time: VTime
    message: str
    evidence: tuple[tuple[str, object], ...] = ()


class Checker(ABC):
    """An invariant checker. Subclasses append to ``violations``; they never raise."""

    name: str = "checker"

    def __init__(self) -> None:
        self.violations: list[Violation] = []

    @property
    def ok(self) -> bool:
        return not self.violations

    @abstractmethod
    def on_step(self, step: StepRecord) -> None: ...


class TraceCollector:
    """Keeps trace records, optionally only the most recent ``limit`` of them."""

    def __init__(self, limit: int | None = None) -> None:
        self.records: deque[TraceRecord] = deque(maxlen=limit)
        self.steps = 0

    def on_step(self, step: StepRecord) -> None:
        self.steps += 1
        self.records.extend(step.records)
