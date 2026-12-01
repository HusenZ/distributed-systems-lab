"""Randomized search for safety violations, and proof that the checker has teeth.

Fast variants run on every `make check`; `@pytest.mark.slow` variants are the phase gates
(`make test-sim`).
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from dslab.core.vtime import ms, s
from dslab.experiments.scenario import Scenario
from dslab.experiments.sweep import sweep
from dslab.faults.nemesis import NemesisConfig
from dslab.faults.schedule import Crash, ScheduledFault
from dslab.faults.targets import CurrentLeader
from dslab.network.latency import LogNormal
from dslab.network.policy import LinkPolicy
from dslab.protocols.raft import RaftConfig

HUNT = Scenario(
    protocol="raft",
    nodes=5,
    duration=s(5),
    link=LinkPolicy(latency=LogNormal(ms(5), 0.5, cap=ms(200)), drop_prob=0.05, dup_prob=0.02),
    nemesis=NemesisConfig(mean_interval=ms(100), max_down=2, stop_at=s(2),
                          weight_targeted_crash_point=6, restart_delay_max=ms(30)),
)

SAFETY_BUGS = ["vote_twice", "forget_vote_on_restart", "reply_before_persist",
               "count_stale_votes"]


def with_bug(bug: str) -> Scenario:
    return replace(HUNT, raft=RaftConfig(bugs=frozenset({bug})))


def test_correct_raft_survives_chaos_fast() -> None:
    result = sweep(HUNT, range(80), workers=None)
    assert result.failing == ()


def test_chaos_ends_with_a_working_cluster() -> None:
    """Liveness: after the nemesis stops (t=2s) and heals everything, a leader emerges."""
    for report in sweep(HUNT, range(40), workers=None).reports:
        elections = report.metrics["elections"]
        assert isinstance(elections, dict)
        assert elections["leaders_elected"] >= 1, report.seed


def test_vote_twice_is_caught_fast() -> None:
    result = sweep(with_bug("vote_twice"), range(60), workers=None)
    assert result.failing, "the checker missed a planted double-vote bug"
    assert all(r.violations[0].invariant == "election_safety" for r in result.failing)


def test_leader_recovery_time_after_crash() -> None:
    """AC-LIVE-1 (phase 4 form): p99 time-to-new-leader after a leader crash < 1s."""
    scenario = Scenario(protocol="raft", nodes=5, duration=s(3),
                        faults=(ScheduledFault(s(1), Crash(CurrentLeader())),))
    times = []
    for report in sweep(scenario, range(200), workers=None).reports:
        elections = report.metrics["elections"]
        assert isinstance(elections, dict) and elections["recovery_max"] is not None
        times.append(elections["recovery_max"])
    times.sort()
    p99 = times[int(len(times) * 0.99) - 1]
    assert p99 < ms(1000), f"p99 recovery {p99}µs"


@pytest.mark.slow
def test_correct_raft_survives_chaos_gate() -> None:
    result = sweep(HUNT, range(2000), workers=None)
    assert result.failing == ()


@pytest.mark.slow
@pytest.mark.parametrize("bug", SAFETY_BUGS)
def test_every_planted_safety_bug_is_detected_gate(bug: str) -> None:
    result = sweep(with_bug(bug), range(2000), workers=None)
    assert result.failing, f"planted bug {bug!r} went undetected in 2000 seeds"
