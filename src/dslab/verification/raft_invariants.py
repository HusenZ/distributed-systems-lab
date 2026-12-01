"""Raft safety properties (Figure 3 of the extended paper), checked from the trace.

Implemented now (roadmap phase 4):
* Election Safety: at most one leader can be elected in a given term.

The log properties (Leader Append-Only, Log Matching, Leader Completeness, State Machine
Safety, commit soundness) arrive with log replication in phase 5.
"""

from __future__ import annotations

from dslab.core.engine import StepRecord
from dslab.core.trace import RecordKind
from dslab.core.types import NodeId
from dslab.verification.observer import Checker, Violation


class ElectionSafetyChecker(Checker):
    """Flags two different nodes announcing leadership of the same term.

    Two nodes *believing* they are leader in DIFFERENT terms at the same moment is legal
    (the old leader just hasn't heard about the new term yet) and is not flagged.
    """

    name = "election_safety"

    def __init__(self) -> None:
        super().__init__()
        self.leader_of_term: dict[int, NodeId] = {}

    def on_step(self, step: StepRecord) -> None:
        for r in step.records:
            if r.kind is not RecordKind.ANNOTATE or r.get("event") != "became_leader":
                continue
            term = r.get("term")
            assert isinstance(term, int) and r.node is not None
            first = self.leader_of_term.setdefault(term, r.node)
            if first != r.node:
                self.violations.append(Violation(
                    self.name, r.step, r.time,
                    f"two leaders in term {term}: {first} and {r.node}",
                    (("term", term), ("first_leader", first), ("second_leader", r.node),
                     ("second_votes", r.get("votes"))),
                ))
