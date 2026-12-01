"""The contract between a protocol and the node host that runs it.

A protocol instance can see only: its own state, messages delivered to it, its own drifting
local clock and timers, and its own PRNG stream. It cannot reach other nodes, global
virtual time, the network or the engine. That restriction is what makes this a simulation
of a distributed system rather than a program that pretends to be one.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import ClassVar, Protocol

from dslab.core.effects import Effect
from dslab.core.rng import Rng
from dslab.core.storage import DiskView
from dslab.core.types import NodeId


class NodeContext(Protocol):
    """Read-only facilities a host offers to the protocol running on it."""

    @property
    def node_id(self) -> NodeId: ...

    @property
    def peers(self) -> tuple[NodeId, ...]:
        """Other members of the (static) cluster, in sorted order."""
        ...

    @property
    def rng(self) -> Rng:
        """This node's private stream for this incarnation."""
        ...

    def local_time(self) -> int:
        """The node's own, possibly drifting, clock. NOT global virtual time."""
        ...


@dataclass(frozen=True, slots=True)
class NodeView:
    """What the node believes, for observers, fault targeting and the UI."""

    role: str
    term: int | None = None
    leader_hint: NodeId | None = None
    details: tuple[tuple[str, object], ...] = ()


class ProtocolNode(ABC):
    @abstractmethod
    def on_message(self, src: NodeId, msg: object, ctx: NodeContext) -> list[Effect]: ...

    @abstractmethod
    def on_timer(self, name: str, ctx: NodeContext) -> list[Effect]: ...

    @abstractmethod
    def view(self) -> NodeView: ...

    @abstractmethod
    def debug_state(self) -> object:
        """Complete volatile state as a canonically encodable value (for state hashing)."""


class ProtocolFactory(ABC):
    """Builds a protocol instance from durable state only (first boot or after a crash)."""

    name: ClassVar[str]

    @abstractmethod
    def boot(self, ctx: NodeContext, disk: DiskView) -> tuple[ProtocolNode, list[Effect]]: ...
