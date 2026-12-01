"""The generic, protocol-agnostic host that runs one protocol instance."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from dslab.core.events import ScheduledEvent
from dslab.core.rng import Rng
from dslab.core.types import NodeId, VTime
from dslab.protocols.base import ProtocolNode
from dslab.world.clock import LocalClock
from dslab.world.disk import SimulatedDisk


class NodeStatus(StrEnum):
    UP = "up"
    DOWN = "down"


@dataclass(frozen=True, slots=True)
class TimerFire:
    """Payload of a TIMER event. Carries the incarnation that armed it."""

    node: NodeId
    name: str
    incarnation: int


@dataclass(slots=True, eq=False)
class TimerHandle:
    """A named timer. ``deadline`` can move later without touching the heap (lazy reset)."""

    name: str
    deadline: VTime
    event: ScheduledEvent

    def __canonical__(self) -> object:
        return ("Timer", self.name, self.deadline, self.event.seq)


@dataclass(slots=True)
class NodeStats:
    """Observer-only counters. Invisible to the protocol."""

    messages_sent: int = 0
    messages_received: int = 0
    crashes: int = 0
    boots: int = 0


class HostContext:
    """Implements ``protocols.base.NodeContext`` for one incarnation of one node."""

    __slots__ = ("_host", "_now", "_rng")

    def __init__(self, host: NodeHost, rng: Rng, now: Callable[[], VTime]) -> None:
        # ``now`` must be a bound method (e.g. engine.current_time) so deep copies of the
        # world rebind it to the copied engine. A lambda would keep pointing at the original.
        self._host = host
        self._rng = rng
        self._now = now

    @property
    def node_id(self) -> NodeId:
        return self._host.node_id

    @property
    def peers(self) -> tuple[NodeId, ...]:
        return self._host.peers

    @property
    def rng(self) -> Rng:
        return self._rng

    def local_time(self) -> int:
        return self._host.clock.local_time(self._now())


class NodeHost:
    __slots__ = (
        "clock",
        "crash_after",
        "ctx",
        "disk",
        "incarnation",
        "lamport",
        "node_id",
        "peers",
        "protocol",
        "stats",
        "status",
        "timers",
    )

    def __init__(self, node_id: NodeId, peers: tuple[NodeId, ...], clock: LocalClock) -> None:
        self.node_id = node_id
        self.peers = peers
        self.status = NodeStatus.DOWN
        self.incarnation = 0  # becomes 1 on first boot
        self.disk = SimulatedDisk()
        self.clock = clock
        self.protocol: ProtocolNode | None = None  # None while DOWN: volatile state is gone
        self.ctx: HostContext | None = None
        self.timers: dict[str, TimerHandle] = {}
        self.lamport = 0
        self.crash_after: int | None = None
        self.stats = NodeStats()

    @property
    def is_up(self) -> bool:
        return self.status is NodeStatus.UP

    def fingerprint(self) -> object:
        return (
            "host",
            self.node_id,
            self.status,
            self.incarnation,
            self.clock,
            self.lamport,
            self.crash_after,
            self.disk.fingerprint(),
            tuple(self.timers[name] for name in sorted(self.timers)),
            self.ctx.rng if self.ctx is not None else None,
            self.protocol.debug_state() if self.protocol is not None else None,
        )
