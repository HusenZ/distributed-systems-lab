"""Ping-pong: each node periodically pings a random peer, which answers with a pong.

Also persists a boot counter, to exercise durable state across crashes.
"""

from __future__ import annotations

from dataclasses import dataclass

from dslab.core.effects import Effect, PersistKV, Send, SetTimer, annotate
from dslab.core.storage import DiskView
from dslab.core.types import Duration, NodeId
from dslab.core.vtime import ms
from dslab.protocols.base import NodeContext, NodeView, ProtocolFactory, ProtocolNode


@dataclass(frozen=True, slots=True)
class Ping:
    seq: int


@dataclass(frozen=True, slots=True)
class Pong:
    seq: int


@dataclass(frozen=True, slots=True)
class PingConfig:
    interval: Duration = ms(100)
    jitter: Duration = ms(20)


class PingNode(ProtocolNode):
    __slots__ = ("boots", "config", "pongs_received", "sent")

    def __init__(self, config: PingConfig, boots: int) -> None:
        self.config = config
        self.boots = boots
        self.sent = 0
        self.pongs_received = 0

    def _next_delay(self, ctx: NodeContext) -> Duration:
        return self.config.interval + ctx.rng.uniform_int(0, self.config.jitter)

    def on_timer(self, name: str, ctx: NodeContext) -> list[Effect]:
        if name != "ping":
            raise ValueError(f"unknown timer {name!r}")
        effects: list[Effect] = []
        if ctx.peers:
            self.sent += 1
            effects.append(Send(ctx.rng.choice(ctx.peers), Ping(self.sent)))
        effects.append(SetTimer("ping", self._next_delay(ctx)))
        return effects

    def on_message(self, src: NodeId, msg: object, ctx: NodeContext) -> list[Effect]:
        match msg:
            case Ping(seq=seq):
                return [Send(src, Pong(seq))]
            case Pong(seq=seq):
                self.pongs_received += 1
                return [annotate("pong", peer=src, seq=seq)]
            case _:
                raise TypeError(f"unexpected message {msg!r}")

    def view(self) -> NodeView:
        return NodeView("pinger", details=(("boots", self.boots), ("sent", self.sent),
                                           ("pongs", self.pongs_received)))

    def debug_state(self) -> object:
        return ("ping", self.boots, self.sent, self.pongs_received)


class PingFactory(ProtocolFactory):
    name = "ping"

    def __init__(self, config: PingConfig | None = None) -> None:
        self.config = config or PingConfig()

    def boot(self, ctx: NodeContext, disk: DiskView) -> tuple[ProtocolNode, list[Effect]]:
        previous = disk.get("boots", 0)
        assert isinstance(previous, int)
        node = PingNode(self.config, previous + 1)
        first_delay = ctx.rng.uniform_int(0, self.config.interval)
        return node, [PersistKV("boots", node.boots), SetTimer("ping", first_delay)]
