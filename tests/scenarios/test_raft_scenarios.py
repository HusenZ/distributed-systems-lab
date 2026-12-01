"""Scripted Raft experiments in a full World: elections, crashes, partitions, recovery."""

from __future__ import annotations

from dslab.core.trace import RecordKind
from dslab.core.vtime import ms, s
from dslab.experiments.scenario import Scenario, build_world
from dslab.faults.schedule import (
    Crash,
    HealAllPartitions,
    Isolate,
    OneWay,
    PartitionGroups,
    Restart,
    ScheduledFault,
    install,
)
from dslab.faults.targets import AllDown, CurrentLeader, Node
from dslab.verification.raft_invariants import ElectionSafetyChecker
from dslab.world.world import World
from tests.helpers import Recorder, believed_leaders, leaders_by_term

BASE = Scenario(protocol="raft", nodes=5, duration=s(10))


def start(scenario: Scenario, *faults: ScheduledFault) -> tuple[World, Recorder,
                                                                 ElectionSafetyChecker]:
    world = build_world(scenario)
    install(world, faults)
    rec, safety = Recorder(), ElectionSafetyChecker()
    world.engine.add_observer(rec)
    world.engine.add_observer(safety)
    return world, rec, safety


def test_stable_network_elects_one_leader_quickly() -> None:
    for seed in range(30):
        world, rec, safety = start(BASE.with_seed(seed))
        world.run_until(s(3))
        assert safety.ok
        first = rec.annotations("became_leader")[0]
        assert first.time < ms(1000), f"seed {seed}: first leader at {first.time}"
        terms = {v.term for v in world.views().values() if v is not None}
        assert len(terms) == 1  # everyone converged on the leader's term
        assert len(believed_leaders(world)) == 1


def test_leader_crash_triggers_a_new_election_and_old_leader_rejoins() -> None:
    world, rec, safety = start(
        BASE.with_seed(4),
        ScheduledFault(s(1), Crash(CurrentLeader())),
        ScheduledFault(s(3), Restart(AllDown())),
    )
    world.run_until(s(5))
    crashed = rec.of(RecordKind.CRASH)[0].node
    old_term = max(t for t, nodes in leaders_by_term(rec.records).items() if crashed in nodes)
    successors = [r for r in rec.annotations("became_leader") if r.time > s(1)]
    assert successors and successors[0].node != crashed
    assert successors[0].get("term") > old_term  # type: ignore[operator]
    assert successors[0].time - s(1) < ms(1000)
    # The restarted node recovers its durable term and follows the new leader.
    assert crashed is not None
    view = world.view(crashed)
    assert view is not None and view.role == "follower"
    assert view.leader_hint == successors[-1].node
    assert safety.ok


def test_minority_partition_cannot_elect_a_leader() -> None:
    nodes = ("n1", "n2", "n3", "n4", "n5")
    world, rec, safety = start(
        BASE.with_seed(9),
        ScheduledFault(s(1), PartitionGroups("split", (nodes[:2], nodes[2:]))),
    )
    world.run_until(s(6))
    after = [r for r in rec.annotations("became_leader") if r.time > s(1)]
    assert all(r.node in nodes[2:] for r in after)  # only the majority side can win
    majority_leaders = [n for _, n in believed_leaders(world) if n in nodes[2:]]
    assert len(majority_leaders) == 1
    assert safety.ok


def test_isolated_leader_keeps_believing_until_healed_then_steps_down() -> None:
    world, rec, safety = start(
        BASE.with_seed(2),
        ScheduledFault(s(1), Isolate("iso", CurrentLeader())),
        ScheduledFault(s(4), HealAllPartitions()),
    )
    world.run_until(s(3))
    old = rec.annotations("became_leader")[0]
    beliefs = believed_leaders(world)
    # Two nodes believe they lead, in DIFFERENT terms. Legal Raft, not a violation.
    assert len(beliefs) == 2
    assert len({term for term, _ in beliefs}) == 2
    assert (old.get("term"), old.node) in beliefs
    assert safety.ok
    world.run_until(s(5))
    assert len(believed_leaders(world)) == 1
    stepped = [r for r in rec.annotations("stepped_down") if r.node == old.node and
               r.get("from_role") == "leader"]
    assert stepped and stepped[0].time >= s(4)
    assert safety.ok


def test_one_way_partition_lets_a_deaf_follower_depose_a_healthy_leader() -> None:
    """A follower that cannot hear the leader (but can still send) times out and forces an
    election, deposing a leader that was working fine for everyone else.

    With empty logs the deaf node simply wins and the cluster settles under it. Once logs
    exist (phase 5) a lagging deaf node cannot win and keeps disrupting: the motivation for
    PreVote and CheckQuorum (roadmap phase 9).
    """
    world = build_world(BASE.with_seed(6))
    rec = Recorder()
    world.engine.add_observer(rec)
    world.run_until(s(1))
    leader = believed_leaders(world)[0][1]
    victim = next(n for n in world.node_ids if n != leader)
    install(world, [ScheduledFault(s(1), OneWay("deaf", ((leader, victim),)))])
    world.run_until(s(6))
    assert any(r.node == victim for r in rec.annotations("became_candidate") if r.time > s(1))
    deposed = [r for r in rec.annotations("stepped_down")
               if r.node == leader and r.get("from_role") == "leader"]
    assert deposed and deposed[0].get("cause") == "RequestVote"
    assert len(believed_leaders(world)) == 1
    assert believed_leaders(world)[0][1] != leader


def test_majority_down_means_no_leader_until_restart() -> None:
    world, rec, safety = start(
        BASE.with_seed(12),
        ScheduledFault(s(1), Crash(Node("n1"))),
        ScheduledFault(s(1), Crash(Node("n2"))),
        ScheduledFault(s(1), Crash(Node("n3"))),
        ScheduledFault(s(4), Restart(AllDown())),
    )
    world.run_until(s(4) - 1)
    stranded = [r for r in rec.annotations("became_leader") if s(1) < r.time < s(4)]
    assert stranded == []
    world.run_until(s(6))
    assert len(believed_leaders(world)) == 1
    assert safety.ok
