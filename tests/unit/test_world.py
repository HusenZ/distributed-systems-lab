"""Node host mechanics: timers, drift, crashes, restarts, crash points, durable disk."""

from __future__ import annotations

from collections.abc import Iterable

import pytest

from dslab.core.effects import (
    CancelTimer,
    Effect,
    PersistKV,
    Send,
    SetTimer,
    annotate,
)
from dslab.core.storage import DiskView
from dslab.core.trace import RecordKind
from dslab.network.latency import Constant
from dslab.network.policy import LinkPolicy
from dslab.network.topology import PartitionRule
from dslab.protocols.base import NodeContext
from dslab.protocols.toy.ping import PingFactory
from dslab.world.actions import AddPartition, CrashNode, RestartNode
from dslab.world.world import ProtocolError, World, WorldConfig
from tests.helpers import Call, Recorder, Script, ScriptedFactory, ScriptedNode

LINK_1MS = LinkPolicy(latency=Constant(1000))


def make_world(
    script: Script, nodes: Iterable[str] = ("n1", "n2"), **cfg: object
) -> tuple[World, ScriptedFactory, Recorder]:
    factory = ScriptedFactory(script)
    config = WorldConfig(
        node_ids=tuple(nodes), seed=1, default_link=LINK_1MS, **cfg  # type: ignore[arg-type]
    )
    world = World(config, factory)
    rec = Recorder()
    world.engine.add_observer(rec)
    return world, factory, rec


class TimerScript(Script):
    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        return [SetTimer("t", 1000)]

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        return [annotate("fired", local=ctx.local_time())]


def test_nodes_boot_at_time_zero() -> None:
    world, _, rec = make_world(Script())
    world.run_until(0)
    assert world.up_nodes() == ("n1", "n2")
    assert [r.node for r in rec.of(RecordKind.NODE_START)] == ["n1", "n2"]
    assert all(world.host(n).incarnation == 1 for n in world.node_ids)


def test_timer_respects_local_clock_drift() -> None:
    # n2's clock runs 10% fast, so its 1000µs local timer fires after ~909µs virtual.
    world, _, rec = make_world(TimerScript(), clock_drift_ppm=(("n2", 100_000),))
    world.run_until(5000)
    fired = {r.node: r.time for r in rec.annotations("fired")}
    assert fired == {"n1": 1000, "n2": 910}


class ResetScript(Script):
    """Re-arms timer t on every message, like a follower's election timer."""

    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        if ctx.node_id == "n1":
            return [SetTimer("t", 100_000)]
        return [SetTimer("send", 10_000)]

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        if name == "send":
            return [Send("n1", "reset"), SetTimer("send", 10_000)]
        return [annotate("expired")]

    def on_message(self, node: ScriptedNode, src: str, msg: object,
                   ctx: NodeContext) -> Iterable[Effect]:
        return [SetTimer("t", 100_000)]


def test_lazy_timer_reset_never_fires_while_being_reset() -> None:
    world, _, rec = make_world(ResetScript())
    world.run_until(1_000_000)
    assert rec.annotations("expired") == []
    # n2 now stops resetting n1's timer: crash it and check expiry 100ms after the last reset.
    world.schedule_fault(world.now, CrashNode("n2"))
    world.run_until(world.now + 200_000)
    last_reset = max(r.time for r in rec.of(RecordKind.DELIVER, dst="n1"))
    assert [r.time for r in rec.annotations("expired")] == [last_reset + 100_000]
    # Lazy reset keeps the heap small: no dead entry per reset.
    assert world.engine.pending_count() <= 3


class CancelScript(Script):
    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        return [SetTimer("t", 1000), CancelTimer("t")]

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        raise AssertionError("cancelled timer fired")


def test_cancelled_timer_never_fires() -> None:
    world, _, _ = make_world(CancelScript())
    world.run_until(10_000)


class EchoScript(Script):
    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        boots = disk.get("boots", 0)
        assert isinstance(boots, int)
        effects: list[Effect] = [PersistKV("boots", boots + 1), annotate("boot", n=boots + 1)]
        if ctx.node_id == "n1":
            effects.append(SetTimer("send", 500))
        return effects

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        return [Send("n2", "hello"), SetTimer("send", 5000)]


def test_crash_drops_inbound_and_restart_recovers_durable_state() -> None:
    world, factory, rec = make_world(EchoScript())
    world.schedule_fault(2000, CrashNode("n2"))
    world.schedule_fault(9000, RestartNode("n2"))
    world.run_until(12_000)
    drops = rec.of(RecordKind.DROP, reason="dst_down")
    assert [d.time for d in drops] == [6500]  # the 5.5ms send arrives while n2 is down
    assert [r.get("n") for r in rec.annotations("boot") if r.node == "n2"] == [1, 2]
    assert world.host("n2").incarnation == 2
    assert len(factory.instances["n2"]) == 2  # a fresh protocol instance after restart
    assert world.host("n2").disk.get("boots") == 2


def test_messages_in_flight_from_a_crashed_sender_are_still_delivered() -> None:
    world, _, rec = make_world(EchoScript())
    world.schedule_fault(600, CrashNode("n1"))  # n1 sent at 500, message lands at 1500
    world.run_until(3000)
    assert [r.time for r in rec.of(RecordKind.DELIVER, dst="n2")] == [1500]
    assert world.host("n1").timers == {}


def test_crashed_node_timers_are_cancelled() -> None:
    world, _, _ = make_world(EchoScript())
    world.schedule_fault(100, CrashNode("n1"))
    world.run_until(20_000)
    assert world.host("n1").timers == {}
    assert world.host("n2").stats.messages_received == 0


class MultiEffectScript(Script):
    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        if ctx.node_id == "n1":
            return [SetTimer("go", 100)]
        return []

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        return [Send("n2", "first"), PersistKV("k", 1), Send("n2", "second")]


def test_crash_point_applies_only_the_first_k_effects() -> None:
    world, _, rec = make_world(MultiEffectScript())
    world.schedule_control(50, Call(lambda w: w.arm_crash_point("n1", 1)))
    world.run_until(5000)
    sends = rec.of(RecordKind.SEND)
    assert [r.get("msg") for r in sends] == ["first"]
    assert world.host("n1").disk.get("k") is None  # the persist never happened
    assert not world.host("n1").is_up
    crash = rec.of(RecordKind.CRASH)[0]
    assert crash.get("reason") == "crash_point:1/3"
    assert [r.time for r in rec.of(RecordKind.DELIVER, dst="n2")] == [1100]


def test_partition_cuts_messages_already_in_flight() -> None:
    world, _, rec = make_world(EchoScript())
    rule = PartitionRule.between_groups("p", [("n1",), ("n2",)])
    world.schedule_fault(700, AddPartition(rule))  # after the 500µs send, before 1500 arrival
    world.run_until(1600)
    assert [r.get("reason") for r in rec.of(RecordKind.DROP)] == ["partition_in_flight"]


def test_partition_at_delivery_can_be_disabled() -> None:
    world, _, rec = make_world(EchoScript(), check_at_delivery=False)
    rule = PartitionRule.between_groups("p", [("n1",), ("n2",)])
    world.schedule_fault(700, AddPartition(rule))
    world.run_until(1600)
    assert len(rec.of(RecordKind.DELIVER)) == 1


class SelfSendScript(Script):
    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        return [Send(ctx.node_id, "me")]


def test_protocol_cannot_send_to_itself() -> None:
    world, _, _ = make_world(SelfSendScript())
    with pytest.raises(ProtocolError):
        world.run_until(0)


def test_world_mutations_require_a_step() -> None:
    world = World(WorldConfig(node_ids=("n1",), seed=0), PingFactory())
    with pytest.raises(RuntimeError):
        world.crash("n1")


def test_clock_drift_change_keeps_local_time_continuous() -> None:
    world, _, _ = make_world(Script())
    world.run_until(1_000_000)
    host = world.host("n1")
    before = host.clock.local_time(world.now)
    world.schedule_control(world.now, Call(lambda w: w.set_clock_drift("n1", 200_000)))
    world.run_until(world.now)
    assert host.clock.local_time(world.now) == before
    world.run_until(world.now + 1_000_000)
    assert host.clock.local_time(world.now) == before + 1_200_000
