"""Test helpers: a scriptable protocol, a fake node context, and trace queries."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from dslab.core.effects import Effect
from dslab.core.engine import StepRecord
from dslab.core.rng import Rng
from dslab.core.storage import DiskView
from dslab.core.trace import RecordKind, TraceRecord
from dslab.core.types import NodeId, VTime
from dslab.protocols.base import NodeContext, NodeView, ProtocolFactory, ProtocolNode
from dslab.world.world import World


class Script:
    """Override any of these to script a protocol's behaviour in a test."""

    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        return ()

    def on_message(
        self, node: ScriptedNode, src: NodeId, msg: object, ctx: NodeContext
    ) -> Iterable[Effect]:
        return ()

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        return ()


class ScriptedNode(ProtocolNode):
    def __init__(self, script: Script, node_id: NodeId) -> None:
        self.script = script
        self.node_id = node_id
        self.events: list[tuple[object, ...]] = []

    def on_message(self, src: NodeId, msg: object, ctx: NodeContext) -> list[Effect]:
        self.events.append(("msg", src, msg, ctx.local_time()))
        return list(self.script.on_message(self, src, msg, ctx))

    def on_timer(self, name: str, ctx: NodeContext) -> list[Effect]:
        self.events.append(("timer", name, ctx.local_time()))
        return list(self.script.on_timer(self, name, ctx))

    def view(self) -> NodeView:
        return NodeView("scripted")

    def debug_state(self) -> object:
        return ("scripted", tuple(self.events))


class ScriptedFactory(ProtocolFactory):
    name = "scripted"

    def __init__(self, script: Script) -> None:
        self.script = script
        self.instances: dict[NodeId, list[ScriptedNode]] = defaultdict(list)

    def boot(self, ctx: NodeContext, disk: DiskView) -> tuple[ProtocolNode, list[Effect]]:
        node = ScriptedNode(self.script, ctx.node_id)
        self.instances[ctx.node_id].append(node)
        return node, list(self.script.boot(node, ctx, disk))


@dataclass
class FakeContext:
    """A NodeContext for driving a protocol state machine directly, without a World."""

    node_id: NodeId
    peers: tuple[NodeId, ...]
    rng: Rng = field(default_factory=lambda: Rng(1))
    now: int = 0

    def local_time(self) -> int:
        return self.now


@dataclass(frozen=True)
class Call:
    """A CONTROL action that runs an arbitrary function inside a step (tests only)."""

    fn: Callable[[World], None]

    def apply(self, world: World) -> None:
        self.fn(world)


class Recorder:
    """Observer that keeps every trace record."""

    def __init__(self) -> None:
        self.records: list[TraceRecord] = []

    def on_step(self, step: StepRecord) -> None:
        self.records.extend(step.records)

    def of(self, kind: RecordKind, **match: object) -> list[TraceRecord]:
        return [r for r in self.records
                if r.kind is kind and all(r.get(k) == v for k, v in match.items())]

    def annotations(self, event: str) -> list[TraceRecord]:
        return self.of(RecordKind.ANNOTATE, event=event)


def leaders_by_term(records: Iterable[TraceRecord]) -> dict[int, set[NodeId]]:
    out: dict[int, set[NodeId]] = defaultdict(set)
    for r in records:
        if r.kind is RecordKind.ANNOTATE and r.get("event") == "became_leader":
            term = r.get("term")
            assert isinstance(term, int) and r.node is not None
            out[term].add(r.node)
    return out


def believed_leaders(world: World) -> list[tuple[int, NodeId]]:
    found = []
    for n in world.up_nodes():
        v = world.view(n)
        if v is not None and v.role == "leader":
            found.append((v.term or 0, n))
    return sorted(found)


def first_time(records: Iterable[TraceRecord], pred: Callable[[TraceRecord], bool]) -> VTime | None:
    for r in records:
        if pred(r):
            return r.time
    return None
