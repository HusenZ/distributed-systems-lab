"""Declarative, targeted faults carried by CONTROL events."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from dslab.core.types import NodeId, VTime
from dslab.faults.targets import Target
from dslab.network.policy import LinkPolicy
from dslab.network.topology import PartitionRule
from dslab.world.actions import ControlAction
from dslab.world.world import World


@dataclass(frozen=True, slots=True)
class Crash:
    target: Target

    def apply(self, world: World) -> None:
        nodes = self.target.resolve(world, world.fault_rng)
        if not nodes:
            world.note(None, fault="crash", skipped="no node matched target",
                       target=type(self.target).__name__)
        for n in nodes:
            world.crash(n)


@dataclass(frozen=True, slots=True)
class Restart:
    target: Target

    def apply(self, world: World) -> None:
        for n in self.target.resolve(world, world.fault_rng):
            world.restart(n)


@dataclass(frozen=True, slots=True)
class CrashPoint:
    """Crash the target after it applies ``after_effects`` effects of its next activation."""

    target: Target
    after_effects: int

    def apply(self, world: World) -> None:
        for n in self.target.resolve(world, world.fault_rng):
            world.arm_crash_point(n, self.after_effects)


@dataclass(frozen=True, slots=True)
class PartitionGroups:
    rule_id: str
    groups: tuple[tuple[NodeId, ...], ...]

    def apply(self, world: World) -> None:
        world.add_partition(PartitionRule.between_groups(self.rule_id, self.groups))


@dataclass(frozen=True, slots=True)
class OneWay:
    """Block messages from ``src`` to ``dst`` only (asymmetric partition)."""

    rule_id: str
    pairs: tuple[tuple[NodeId, NodeId], ...]

    def apply(self, world: World) -> None:
        world.add_partition(PartitionRule.one_way(self.rule_id, self.pairs))


@dataclass(frozen=True, slots=True)
class Isolate:
    """Cut the target off from every other node (e.g. isolate the current leader)."""

    rule_id: str
    target: Target

    def apply(self, world: World) -> None:
        nodes = self.target.resolve(world, world.fault_rng)
        if not nodes:
            world.note(None, fault="isolate", skipped="no node matched target",
                       target=type(self.target).__name__)
            return
        world.add_partition(PartitionRule.isolate(self.rule_id, nodes[0], world.node_ids))


@dataclass(frozen=True, slots=True)
class Heal:
    rule_id: str

    def apply(self, world: World) -> None:
        world.remove_partition(self.rule_id)


@dataclass(frozen=True, slots=True)
class HealAllPartitions:
    def apply(self, world: World) -> None:
        world.heal_all()


@dataclass(frozen=True, slots=True)
class SetDefaultLink:
    policy: LinkPolicy

    def apply(self, world: World) -> None:
        world.set_default_link_policy(self.policy)


@dataclass(frozen=True, slots=True)
class ClockDrift:
    node: NodeId
    drift_ppm: int

    def apply(self, world: World) -> None:
        world.set_clock_drift(self.node, self.drift_ppm)


@dataclass(frozen=True, slots=True)
class ScheduledFault:
    at: VTime
    action: ControlAction


def install(world: World, faults: Iterable[ScheduledFault]) -> None:
    """Schedule faults in the given order (ties at the same time keep that order)."""
    for f in faults:
        world.schedule_control(f.at, f.action)


def groups(*gs: Sequence[NodeId]) -> tuple[tuple[NodeId, ...], ...]:
    return tuple(tuple(g) for g in gs)
