"""Flooding broadcast: the origin sends a rumor; every node forwards it once to all peers.

Useful for network property tests: with a partition in place, exactly the nodes reachable
from the origin (through up links and up nodes) should deliver the rumor.
"""

from __future__ import annotations

from dataclasses import dataclass

from dslab.core.effects import Effect, PersistKV, Send, SetTimer, annotate
from dslab.core.storage import DiskView
from dslab.core.types import Duration, NodeId
from dslab.core.vtime import ms
from dslab.protocols.base import NodeContext, NodeView, ProtocolFactory, ProtocolNode


@dataclass(frozen=True, slots=True)
class Rumor:
    rumor_id: str
    origin: NodeId
    hops: int


@dataclass(frozen=True, slots=True)
class FloodConfig:
    origin: NodeId = "n1"
    rumor_id: str = "r1"
    start_after: Duration = ms(1)


class FloodNode(ProtocolNode):
    __slots__ = ("config", "seen")

    def __init__(self, config: FloodConfig, seen: set[str]) -> None:
        self.config = config
        self.seen = seen  # membership checks only; never iterated for decisions

    def _accept(self, rumor: Rumor, src: NodeId | None, ctx: NodeContext) -> list[Effect]:
        self.seen.add(rumor.rumor_id)
        effects: list[Effect] = [
            PersistKV(f"seen:{rumor.rumor_id}", True),
            annotate("delivered", rumor_id=rumor.rumor_id, hops=rumor.hops),
        ]
        forward = Rumor(rumor.rumor_id, rumor.origin, rumor.hops + 1)
        effects.extend(Send(p, forward) for p in ctx.peers if p != src)
        return effects

    def on_timer(self, name: str, ctx: NodeContext) -> list[Effect]:
        if name != "originate":
            raise ValueError(f"unknown timer {name!r}")
        if self.config.rumor_id in self.seen:
            return []
        return self._accept(Rumor(self.config.rumor_id, ctx.node_id, 0), None, ctx)

    def on_message(self, src: NodeId, msg: object, ctx: NodeContext) -> list[Effect]:
        if not isinstance(msg, Rumor):
            raise TypeError(f"unexpected message {msg!r}")
        if msg.rumor_id in self.seen:
            return []
        return self._accept(msg, src, ctx)

    def view(self) -> NodeView:
        return NodeView("flooder", details=(("seen", tuple(sorted(self.seen))),))

    def debug_state(self) -> object:
        return ("flood", frozenset(self.seen))


class FloodFactory(ProtocolFactory):
    name = "flood"

    def __init__(self, config: FloodConfig | None = None) -> None:
        self.config = config or FloodConfig()

    def boot(self, ctx: NodeContext, disk: DiskView) -> tuple[ProtocolNode, list[Effect]]:
        seen = {k.removeprefix("seen:") for k, _ in disk.kv if k.startswith("seen:")}
        node = FloodNode(self.config, seen)
        effects: list[Effect] = []
        if ctx.node_id == self.config.origin and self.config.rumor_id not in seen:
            effects.append(SetTimer("originate", self.config.start_after))
        return node, effects
