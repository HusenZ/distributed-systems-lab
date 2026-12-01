"""Property-based tests (Hypothesis) for the queue, codec, topology and network semantics."""

from __future__ import annotations

import math
from collections.abc import Iterable

from hypothesis import given, settings
from hypothesis import strategies as st

from dslab.core.codec import canonical
from dslab.core.effects import Effect, Send, SetTimer
from dslab.core.events import EventKind, ScheduledEvent
from dslab.core.queue import EventQueue
from dslab.core.storage import DiskView
from dslab.core.trace import RecordKind
from dslab.network.latency import Constant, LogNormal, Uniform
from dslab.network.policy import LinkPolicy
from dslab.network.topology import PartitionRule, Topology
from dslab.protocols.base import NodeContext
from dslab.protocols.toy.flood import FloodFactory
from dslab.protocols.toy.ping import PingFactory
from dslab.world.actions import AddPartition
from dslab.world.world import World, WorldConfig
from tests.helpers import Recorder, Script, ScriptedFactory, ScriptedNode

NODES = ("n1", "n2", "n3", "n4", "n5")

# --------------------------------------------------------------------------- event queue


class SmallQueue(EventQueue):
    COMPACT_MIN = 4  # exercise compaction constantly


@given(st.lists(st.tuples(st.integers(0, 50), st.booleans()), min_size=1, max_size=200))
def test_queue_pops_live_events_in_key_order(ops: list[tuple[int, bool]]) -> None:
    q = SmallQueue()
    live: list[tuple[int, int]] = []
    for seq, (time, cancel) in enumerate(ops):
        ev = ScheduledEvent(time, 0, seq, EventKind.CONTROL, None, None)
        q.push(ev)
        if cancel:
            q.cancel(ev)
        else:
            live.append((time, seq))
    assert len(q) == len(live)
    popped = []
    while (ev := q.pop()) is not None:
        popped.append((ev.time, ev.seq))
    assert popped == sorted(live)


# --------------------------------------------------------------------------- codec

scalars = st.one_of(st.none(), st.booleans(), st.integers(), st.text(max_size=5),
                    st.binary(max_size=5))
values = st.recursive(
    scalars,
    lambda inner: st.one_of(
        st.lists(inner, max_size=4).map(tuple),
        st.frozensets(st.one_of(st.integers(), st.text(max_size=3)), max_size=4),
        st.dictionaries(st.text(max_size=3), inner, max_size=4),
    ),
    max_leaves=12,
)


def _same(a: object, b: object) -> bool:
    """Structural equality that, unlike ==, distinguishes True from 1 (the codec does too)."""
    return repr(_normalize(a)) == repr(_normalize(b))


def _normalize(v: object) -> object:
    if isinstance(v, frozenset):
        return ("set", sorted(repr(_normalize(x)) for x in v))
    if isinstance(v, dict):
        return ("dict", sorted((k, repr(_normalize(x))) for k, x in v.items()))
    if isinstance(v, tuple):
        return tuple(_normalize(x) for x in v)
    return (type(v).__name__, v)


@given(values, values)
def test_canonical_encoding_is_injective(a: object, b: object) -> None:
    assert (canonical(a) == canonical(b)) == _same(a, b)


# --------------------------------------------------------------------------- topology

rule_ops = st.lists(
    st.tuples(st.booleans(), st.integers(0, 4),
              st.frozensets(st.tuples(st.sampled_from(NODES), st.sampled_from(NODES)),
                            max_size=6)),
    max_size=30,
)


@given(rule_ops)
def test_link_is_up_iff_no_active_rule_blocks_it(
        ops: list[tuple[bool, int, frozenset[tuple[str, str]]]]) -> None:
    topo = Topology(NODES, LinkPolicy())
    model: dict[str, frozenset[tuple[str, str]]] = {}
    for add, slot, pairs in ops:
        rid = f"r{slot}"
        if add and rid not in model:
            topo.add_rule(PartitionRule.one_way(rid, pairs))
            model[rid] = pairs
        elif not add and rid in model:
            topo.remove_rule(rid)
            del model[rid]
    blocked = set().union(*model.values()) if model else set()
    for a in NODES:
        for b in NODES:
            assert topo.link_up(a, b) == ((a, b) not in blocked)


# --------------------------------------------------------------------------- network


class Burst(Script):
    """n1 sends a numbered stream to every peer; receivers record arrival order."""

    def boot(self, node: ScriptedNode, ctx: NodeContext, disk: DiskView) -> Iterable[Effect]:
        return [SetTimer("tick", 1)] if ctx.node_id == "n1" else []

    def on_timer(self, node: ScriptedNode, name: str, ctx: NodeContext) -> Iterable[Effect]:
        seq = len(node.events)
        if seq > 60:
            return []
        return [*(Send(p, seq) for p in ctx.peers), SetTimer("tick", ctx.rng.uniform_int(1, 300))]


@settings(max_examples=40, deadline=None)
@given(st.integers(0, 10_000), st.integers(10, 5_000), st.floats(0.1, 1.5))
def test_fifo_links_preserve_per_link_order(seed: int, median: int, sigma: float) -> None:
    link = LinkPolicy(latency=LogNormal(median=median, sigma=sigma), fifo=True, dup_prob=0.1)
    factory = ScriptedFactory(Burst())
    world = World(WorldConfig(node_ids=NODES[:3], seed=seed, default_link=link), factory)
    world.run_until(10_000_000)
    for receiver in ("n2", "n3"):
        got = [e[2] for e in factory.instances[receiver][0].events if e[0] == "msg"]
        # Duplicates may repeat a number, but never go backwards.
        assert got == sorted(got) and len(got) >= 60


@settings(max_examples=25, deadline=None)
@given(st.integers(0, 10_000), st.integers(1, 4))
def test_flooding_reaches_exactly_the_origin_partition(seed: int, cut: int) -> None:
    left, right = NODES[:cut], NODES[cut:]
    link = LinkPolicy(latency=Uniform(100, 5000))
    world = World(WorldConfig(node_ids=NODES, seed=seed, default_link=link), FloodFactory())
    world.schedule_fault(0, AddPartition(PartitionRule.between_groups("p", [left, right])))
    rec = Recorder()
    world.engine.add_observer(rec)
    world.run_until(1_000_000)
    delivered = {r.node for r in rec.annotations("delivered")}
    assert delivered == set(left)  # n1 (the origin) is always in the left group
    for r in rec.of(RecordKind.DELIVER):
        assert (r.get("src") in left) == (r.get("dst") in left)


@settings(max_examples=10, deadline=None)
@given(st.integers(0, 10_000), st.sampled_from([0.05, 0.2, 0.5]))
def test_observed_loss_rate_is_within_binomial_bounds(seed: int, p: float) -> None:
    link = LinkPolicy(latency=Constant(1000), drop_prob=p)
    world = World(WorldConfig(node_ids=NODES, seed=seed, default_link=link), PingFactory())
    rec = Recorder()
    world.engine.add_observer(rec)
    world.run_until(20_000_000)
    lost = len(rec.of(RecordKind.DROP, reason="loss"))
    total = lost + len(rec.of(RecordKind.SEND))
    sd = math.sqrt(total * p * (1 - p))
    assert total > 1000
    assert abs(lost - total * p) < 4 * sd  # ~99.99% two-sided interval
