"""Fault targets, resolved against the world at the moment the fault fires.

Target resolution has a god's-eye view of node beliefs (it is the adversary, not a node).
"""

from __future__ import annotations

from dataclasses import dataclass

from dslab.core.rng import Rng
from dslab.core.types import NodeId
from dslab.world.world import World


@dataclass(frozen=True, slots=True)
class Node:
    node_id: NodeId

    def resolve(self, world: World, rng: Rng) -> tuple[NodeId, ...]:
        return (self.node_id,)


@dataclass(frozen=True, slots=True)
class AllNodes:
    def resolve(self, world: World, rng: Rng) -> tuple[NodeId, ...]:
        return world.node_ids


@dataclass(frozen=True, slots=True)
class AllDown:
    def resolve(self, world: World, rng: Rng) -> tuple[NodeId, ...]:
        return world.down_nodes()


def leaders(world: World) -> list[tuple[int, NodeId]]:
    """(term, node) for every UP node that believes it is leader, highest term first."""
    found: list[tuple[int, NodeId]] = []
    for nid in world.up_nodes():
        view = world.view(nid)
        if view is not None and view.role == "leader":
            found.append((view.term or 0, nid))
    found.sort(key=lambda t: (-t[0], t[1]))
    return found


@dataclass(frozen=True, slots=True)
class CurrentLeader:
    """The UP node that believes it leads the highest term (several may believe it)."""

    def resolve(self, world: World, rng: Rng) -> tuple[NodeId, ...]:
        found = leaders(world)
        return (found[0][1],) if found else ()


@dataclass(frozen=True, slots=True)
class RandomUp:
    count: int = 1

    def resolve(self, world: World, rng: Rng) -> tuple[NodeId, ...]:
        up = world.up_nodes()
        return tuple(sorted(rng.sample(up, min(self.count, len(up)))))


@dataclass(frozen=True, slots=True)
class RandomFollower:
    """A random UP node that does not currently believe it is leader."""

    def resolve(self, world: World, rng: Rng) -> tuple[NodeId, ...]:
        leader_ids = {n for _, n in leaders(world)}
        candidates = [n for n in world.up_nodes() if n not in leader_ids]
        return (rng.choice(candidates),) if candidates else ()


type Target = Node | AllNodes | AllDown | CurrentLeader | RandomUp | RandomFollower
