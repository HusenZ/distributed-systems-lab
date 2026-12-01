"""Liveness and activity metrics derived from the trace."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from dslab.core.engine import StepRecord
from dslab.core.trace import RecordKind
from dslab.core.types import NodeId, VTime


@dataclass(slots=True)
class ElectionMetrics:
    """Election activity and leader-recovery times.

    *Leader lost* starts when the node that most recently became leader crashes or steps
    down; it ends at the next ``became_leader`` from any node. A run can therefore pass every
    safety check and still be useless; these numbers catch that.
    """

    first_leader_at: VTime | None = None
    elections_started: int = 0
    leaders_elected: int = 0
    max_term: int = 0
    recovery_times: list[int] = field(default_factory=list)
    _leader: tuple[NodeId, int] | None = None
    _lost_at: VTime | None = None

    def on_step(self, step: StepRecord) -> None:
        for r in step.records:
            if r.kind is RecordKind.ANNOTATE:
                event = r.get("event")
                term = r.get("term")
                if isinstance(term, int):
                    self.max_term = max(self.max_term, term)
                if event == "became_candidate":
                    self.elections_started += 1
                elif event == "became_leader":
                    assert r.node is not None and isinstance(term, int)
                    self.leaders_elected += 1
                    if self.first_leader_at is None:
                        self.first_leader_at = r.time
                    if self._lost_at is not None:
                        self.recovery_times.append(r.time - self._lost_at)
                        self._lost_at = None
                    self._leader = (r.node, term)
                elif (event == "stepped_down" and r.get("from_role") == "leader"
                      and self._leader is not None and self._leader[0] == r.node):
                    self._mark_lost(r.time)
            elif r.kind is RecordKind.CRASH and self._leader is not None \
                    and self._leader[0] == r.node:
                self._mark_lost(r.time)

    def _mark_lost(self, t: VTime) -> None:
        self._leader = None
        if self._lost_at is None:
            self._lost_at = t

    def summary(self) -> dict[str, object]:
        rt = sorted(self.recovery_times)
        return {
            "first_leader_at": self.first_leader_at,
            "elections_started": self.elections_started,
            "leaders_elected": self.leaders_elected,
            "max_term": self.max_term,
            "leader_recoveries": len(rt),
            "recovery_p50": rt[len(rt) // 2] if rt else None,
            "recovery_max": rt[-1] if rt else None,
        }


@dataclass(slots=True)
class TrafficMetrics:
    sent: int = 0
    delivered: int = 0
    duplicated: int = 0
    drops: Counter[str] = field(default_factory=Counter)
    crashes: int = 0
    restarts: int = 0

    def on_step(self, step: StepRecord) -> None:
        for r in step.records:
            k = r.kind
            if k is RecordKind.SEND:
                self.sent += 1
            elif k is RecordKind.DELIVER:
                self.delivered += 1
            elif k is RecordKind.DUPLICATE:
                self.duplicated += 1
            elif k is RecordKind.DROP:
                self.drops[str(r.get("reason"))] += 1
            elif k is RecordKind.CRASH:
                self.crashes += 1
            elif k is RecordKind.RESTART:
                self.restarts += 1

    def summary(self) -> dict[str, object]:
        return {
            "sent": self.sent,
            "delivered": self.delivered,
            "duplicated": self.duplicated,
            "dropped": dict(sorted(self.drops.items())),
            "crashes": self.crashes,
            "restarts": self.restarts,
        }
