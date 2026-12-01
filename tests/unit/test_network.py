from __future__ import annotations

import pytest

from dslab.core.engine import Engine
from dslab.core.events import EventKind, ScheduledEvent
from dslab.core.rng import Rng
from dslab.core.trace import RecordKind
from dslab.network.latency import Constant, LogNormal, Pareto, Uniform
from dslab.network.network import Network
from dslab.network.policy import LinkPolicy
from dslab.network.topology import PartitionRule, Topology

NODES = ("n1", "n2", "n3", "n4")


def test_latency_models_quantize_and_bound() -> None:
    assert Constant(7).sample(0.3) == 7
    assert Uniform(10, 20).sample(0.0) == 10
    assert Uniform(10, 20).sample(0.999999) == 20
    ln = LogNormal(median=5000, sigma=0.5, cap=20_000)
    assert ln.sample(0.5) == 5000
    assert ln.sample(1.0) == 20_000  # capped tail
    assert Pareto(scale=1000, alpha=2.0).sample(0.0) == 1000
    with pytest.raises(ValueError):
        LinkPolicy(drop_prob=1.5)


def test_partition_rules_compose_and_heal_independently() -> None:
    topo = Topology(NODES, LinkPolicy())
    topo.add_rule(PartitionRule.between_groups("p1", [("n1", "n2"), ("n3", "n4")]))
    topo.add_rule(PartitionRule.isolate("p2", "n1", NODES))
    assert not topo.link_up("n1", "n3") and not topo.link_up("n1", "n2")
    assert topo.link_up("n3", "n4")
    topo.remove_rule("p1")
    # n1 is still isolated by p2 even though p1 also blocked (n1, n3)
    assert not topo.link_up("n1", "n3") and not topo.link_up("n3", "n1")
    assert topo.link_up("n2", "n3")
    topo.remove_rule("p2")
    assert all(topo.link_up(a, b) for a in NODES for b in NODES)


def test_one_way_partition_is_asymmetric() -> None:
    topo = Topology(NODES, LinkPolicy())
    topo.add_rule(PartitionRule.one_way("a", [("n1", "n2")]))
    assert not topo.link_up("n1", "n2")
    assert topo.link_up("n2", "n1")


def test_rule_validation() -> None:
    topo = Topology(NODES, LinkPolicy())
    topo.add_rule(PartitionRule.one_way("a", [("n1", "n2")]))
    with pytest.raises(ValueError):
        topo.add_rule(PartitionRule.one_way("a", [("n2", "n3")]))
    with pytest.raises(ValueError):
        topo.add_rule(PartitionRule.one_way("b", [("n1", "zz")]))
    with pytest.raises(ValueError):
        PartitionRule.between_groups("c", [("n1",), ("n1", "n2")])


def _harness(policy: LinkPolicy) -> tuple[Engine, Network, list[ScheduledEvent]]:
    eng = Engine()
    delivered: list[ScheduledEvent] = []
    eng.register_handler(EventKind.DELIVER, delivered.append)
    eng.register_handler(EventKind.CONTROL, lambda ev: None)
    net = Network(Topology(NODES, policy), Rng(5))
    return eng, net, delivered


def test_network_draws_exactly_four_numbers_per_message() -> None:
    """Fixed draws per message keep the stream aligned when probabilities change."""
    eng, net, _ = _harness(LinkPolicy(latency=Uniform(1, 100), drop_prob=0.5, dup_prob=0.5))
    reference = Rng(5)

    def send_some(ev: ScheduledEvent) -> None:
        for _ in range(25):
            net.submit(eng, "n1", 1, "n2", "x", 0)

    eng._handlers[EventKind.CONTROL] = send_some
    eng.schedule(0, EventKind.CONTROL, None, None)
    eng.step()
    for _ in range(100):
        reference.next_u64()
    assert net._rng.getstate() == reference.getstate()


def test_partition_at_send_drops_with_reason() -> None:
    eng, net, delivered = _harness(LinkPolicy())
    net.topology.add_rule(PartitionRule.one_way("p", [("n1", "n2")]))

    def go(ev: ScheduledEvent) -> None:
        net.submit(eng, "n1", 1, "n2", "blocked", 0)
        net.submit(eng, "n2", 1, "n1", "open", 0)

    eng._handlers[EventKind.CONTROL] = go
    eng.schedule(0, EventKind.CONTROL, None, None)
    step = eng.step()
    assert step is not None
    drops = [r for r in step.records if r.kind is RecordKind.DROP]
    assert len(drops) == 1 and drops[0].get("reason") == "partition_at_send"
    eng.run_until(10_000)
    assert [ev.payload.payload for ev in delivered] == ["open"]  # type: ignore[attr-defined]
