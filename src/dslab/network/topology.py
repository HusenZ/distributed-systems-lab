"""Connectivity and per-link policy.

Partitions are *rules*, not edits to a matrix. Faults overlap: healing partition P1 must
not accidentally heal "isolate n4" (P2). Each rule blocks a set of DIRECTED pairs; a link
is up iff no active rule blocks it. Asymmetric (one-way) partitions are first-class.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from dslab.core.types import NodeId
from dslab.network.policy import LinkPolicy

type Pair = tuple[NodeId, NodeId]


@dataclass(frozen=True, slots=True)
class PartitionRule:
    rule_id: str
    blocked: frozenset[Pair]

    @staticmethod
    def between_groups(rule_id: str, groups: Sequence[Sequence[NodeId]]) -> PartitionRule:
        """Symmetric partition: nodes in different groups cannot talk in either direction.

        Nodes that appear in no group are unaffected.
        """
        seen: set[NodeId] = set()
        for g in groups:
            for n in g:
                if n in seen:
                    raise ValueError(f"node {n} appears in more than one group")
                seen.add(n)
        blocked: set[Pair] = set()
        for i, gi in enumerate(groups):
            for j, gj in enumerate(groups):
                if i != j:
                    blocked.update((a, b) for a in gi for b in gj)
        return PartitionRule(rule_id, frozenset(blocked))

    @staticmethod
    def isolate(rule_id: str, node: NodeId, others: Iterable[NodeId]) -> PartitionRule:
        blocked: set[Pair] = set()
        for o in others:
            if o != node:
                blocked.add((node, o))
                blocked.add((o, node))
        return PartitionRule(rule_id, frozenset(blocked))

    @staticmethod
    def one_way(rule_id: str, pairs: Iterable[Pair]) -> PartitionRule:
        """Asymmetric partition: each (src, dst) pair is blocked in that direction only."""
        return PartitionRule(rule_id, frozenset(pairs))


class Topology:
    __slots__ = ("_blocked_count", "_default", "_overrides", "_rules", "nodes")

    def __init__(self, nodes: Sequence[NodeId], default: LinkPolicy) -> None:
        self.nodes: tuple[NodeId, ...] = tuple(sorted(nodes))
        self._default = default
        self._overrides: dict[Pair, LinkPolicy] = {}
        self._rules: dict[str, PartitionRule] = {}
        self._blocked_count: dict[Pair, int] = {}

    # ------------------------------------------------------------------ connectivity
    def link_up(self, src: NodeId, dst: NodeId) -> bool:
        return self._blocked_count.get((src, dst), 0) == 0

    def add_rule(self, rule: PartitionRule) -> None:
        if rule.rule_id in self._rules:
            raise ValueError(f"partition rule {rule.rule_id!r} already active")
        known = set(self.nodes)
        for a, b in rule.blocked:
            if a not in known or b not in known:
                raise ValueError(f"rule {rule.rule_id!r} names unknown node in ({a}, {b})")
        self._rules[rule.rule_id] = rule
        for pair in rule.blocked:
            self._blocked_count[pair] = self._blocked_count.get(pair, 0) + 1

    def remove_rule(self, rule_id: str) -> PartitionRule:
        rule = self._rules.pop(rule_id)
        for pair in rule.blocked:
            remaining = self._blocked_count[pair] - 1
            if remaining:
                self._blocked_count[pair] = remaining
            else:
                del self._blocked_count[pair]
        return rule

    def has_rule(self, rule_id: str) -> bool:
        return rule_id in self._rules

    def rule_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._rules))

    def blocked_pairs(self) -> tuple[Pair, ...]:
        return tuple(sorted(self._blocked_count))

    # ------------------------------------------------------------------ policies
    @property
    def default_policy(self) -> LinkPolicy:
        return self._default

    def set_default_policy(self, policy: LinkPolicy) -> None:
        self._default = policy

    def policy(self, src: NodeId, dst: NodeId) -> LinkPolicy:
        return self._overrides.get((src, dst), self._default)

    def set_policy(self, src: NodeId, dst: NodeId, policy: LinkPolicy | None) -> None:
        """Override one directed link; ``None`` reverts it to the default policy."""
        if policy is None:
            self._overrides.pop((src, dst), None)
        else:
            self._overrides[(src, dst)] = policy

    def fingerprint(self) -> object:
        return (
            "topology",
            self.nodes,
            self._default,
            tuple(sorted(self._overrides.items())),
            tuple(self._rules[r] for r in sorted(self._rules)),
        )
