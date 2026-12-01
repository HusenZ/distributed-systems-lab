"""Primitive fault actions with concrete targets, carried by FAULT events.

Targeted and randomized faults ("crash the current leader") live in ``dslab.faults`` and
resolve to these primitives at fire time.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from dslab.core.types import NodeId
from dslab.network.policy import LinkPolicy
from dslab.network.topology import PartitionRule

if TYPE_CHECKING:
    from dslab.world.world import World


@dataclass(frozen=True, slots=True)
class StartNode:
    node: NodeId


@dataclass(frozen=True, slots=True)
class CrashNode:
    node: NodeId


@dataclass(frozen=True, slots=True)
class RestartNode:
    node: NodeId


@dataclass(frozen=True, slots=True)
class ArmCrashPoint:
    """Crash ``node`` after it applies ``after_effects`` effects of its next activation."""

    node: NodeId
    after_effects: int


@dataclass(frozen=True, slots=True)
class AddPartition:
    rule: PartitionRule


@dataclass(frozen=True, slots=True)
class RemovePartition:
    rule_id: str


@dataclass(frozen=True, slots=True)
class HealAll:
    pass


@dataclass(frozen=True, slots=True)
class SetLinkPolicy:
    src: NodeId
    dst: NodeId
    policy: LinkPolicy | None  # None reverts to the default


@dataclass(frozen=True, slots=True)
class SetDefaultLinkPolicy:
    policy: LinkPolicy


@dataclass(frozen=True, slots=True)
class SetClockDrift:
    node: NodeId
    drift_ppm: int


type FaultAction = (
    StartNode
    | CrashNode
    | RestartNode
    | ArmCrashPoint
    | AddPartition
    | RemovePartition
    | HealAll
    | SetLinkPolicy
    | SetDefaultLinkPolicy
    | SetClockDrift
)


class ControlAction(Protocol):
    """A higher-layer callback carried by a CONTROL event, applied inside a step."""

    def apply(self, world: World) -> None: ...
