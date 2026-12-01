"""The reproducibility contract (docs/ARCHITECTURE.md AC-DET-1, -2, -4)."""

from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from dslab.core.engine import TiePolicy
from dslab.core.vtime import ms, s
from dslab.experiments.runner import run
from dslab.experiments.scenario import Scenario, build_world
from dslab.faults.nemesis import NemesisConfig
from dslab.network.latency import LogNormal
from dslab.network.policy import LinkPolicy
from dslab.verification.raft_invariants import ElectionSafetyChecker
from tests.helpers import Recorder

ROOT = Path(__file__).resolve().parents[2]

CHAOS = Scenario(
    protocol="raft",
    nodes=5,
    duration=s(4),
    link=LinkPolicy(latency=LogNormal(ms(5), 0.8, cap=ms(300)), drop_prob=0.05, dup_prob=0.03),
    nemesis=NemesisConfig(mean_interval=ms(150), max_down=2, weight_targeted_crash_point=3,
                          restart_delay_max=ms(40)),
    max_clock_drift_ppm=5000,
)

SCENARIOS = {
    "raft-chaos": CHAOS,
    "raft-chaos-perturb": replace(CHAOS, tie_policy=TiePolicy.PERTURB),
    "ping": Scenario(protocol="ping", duration=s(2)),
    "flood": Scenario(protocol="flood", duration=s(1)),
}


def test_same_seed_same_run() -> None:
    for scenario in SCENARIOS.values():
        a, b = run(scenario.with_seed(11)), run(scenario.with_seed(11))
        assert (a.trace_hash, a.state_hash, a.steps) == (b.trace_hash, b.state_hash, b.steps)


def test_different_seeds_differ() -> None:
    hashes = {run(CHAOS.with_seed(seed)).trace_hash for seed in range(5)}
    assert len(hashes) == 5


def test_perturb_explores_a_different_interleaving() -> None:
    fifo = run(CHAOS.with_seed(3))
    perturbed = run(SCENARIOS["raft-chaos-perturb"].with_seed(3))
    assert fifo.trace_hash != perturbed.trace_hash


_CHILD = """
import sys
from dslab.experiments.runner import run
from tests.determinism.test_determinism import SCENARIOS
for name in sorted(SCENARIOS):
    r = run(SCENARIOS[name].with_seed(int(sys.argv[1])))
    print(name, r.trace_hash, r.state_hash)
"""


def _hashes_in_subprocess(seed: int, hash_seed: str) -> str:
    env = {**os.environ, "PYTHONHASHSEED": hash_seed,
           "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(ROOT)])}
    out = subprocess.run([sys.executable, "-c", _CHILD, str(seed)], env=env, cwd=ROOT,
                         capture_output=True, text=True, check=True)
    return out.stdout


@pytest.mark.parametrize("seed", [0, 42])
def test_identical_across_processes_with_different_hash_seeds(seed: int) -> None:
    """String hashing (and so set iteration order) differs per process; results must not."""
    outputs = {_hashes_in_subprocess(seed, h) for h in ("0", "1", "random")}
    assert len(outputs) == 1
    in_process = "".join(
        f"{name} {r.trace_hash} {r.state_hash}\n"
        for name in sorted(SCENARIOS)
        for r in [run(SCENARIOS[name].with_seed(seed))]
    )
    assert outputs == {in_process}


@pytest.mark.parametrize("split", [0, 1, 300, 1500])
def test_snapshot_restore_continues_identically(split: int) -> None:
    scenario = replace(CHAOS, duration=s(12), seed=5)
    original = build_world(scenario)
    original.engine.run_steps(split)
    assert original.engine.step_index == split
    copy = original.snapshot()
    assert copy.state_hash() == original.state_hash()
    original.run_until(scenario.duration)
    copy.run_until(scenario.duration)
    assert copy.engine.trace_hash == original.engine.trace_hash
    assert copy.state_hash() == original.state_hash()
    uninterrupted = build_world(scenario)
    uninterrupted.run_until(scenario.duration)
    assert uninterrupted.engine.trace_hash == original.engine.trace_hash


def test_observers_do_not_perturb_the_run() -> None:
    bare = build_world(CHAOS.with_seed(8))
    bare.run_until(CHAOS.duration)
    observed = build_world(CHAOS.with_seed(8))
    observed.engine.add_observer(Recorder())
    observed.engine.add_observer(ElectionSafetyChecker())
    observed.run_until(CHAOS.duration)
    assert bare.engine.trace_hash == observed.engine.trace_hash
    assert bare.state_hash() == observed.state_hash()
