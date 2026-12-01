"""Headless runs: scenario + seed -> report. No asyncio, no wall clock."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from dslab.core.engine import Observer, StopReason
from dslab.core.types import VTime
from dslab.experiments.scenario import Scenario, build_world
from dslab.verification.metrics import ElectionMetrics, TrafficMetrics
from dslab.verification.observer import Checker, Violation
from dslab.verification.raft_invariants import ElectionSafetyChecker
from dslab.world.world import World


@dataclass(frozen=True)
class RunReport:
    seed: int
    protocol: str
    nodes: int
    final_time: VTime
    steps: int
    stop_reason: StopReason
    trace_hash: str | None
    state_hash: str
    violations: tuple[Violation, ...]
    metrics: dict[str, object]

    @property
    def ok(self) -> bool:
        return not self.violations


def checkers_for(scenario: Scenario) -> list[Checker]:
    if scenario.protocol == "raft":
        return [ElectionSafetyChecker()]
    return []


def run(scenario: Scenario, *, extra_observers: Sequence[Observer] = ()) -> RunReport:
    world = build_world(scenario)
    return run_world(world, scenario, extra_observers=extra_observers)


def run_world(
    world: World, scenario: Scenario, *, extra_observers: Sequence[Observer] = ()
) -> RunReport:
    checkers = checkers_for(scenario)
    elections = ElectionMetrics()
    traffic = TrafficMetrics()
    observers: list[Observer] = [*checkers, elections, traffic, *extra_observers]
    for obs in observers:
        world.engine.add_observer(obs)

    def violated() -> bool:
        return any(c.violations for c in checkers)

    result = world.run_until(
        scenario.duration, stop=violated if scenario.stop_on_violation else None
    )
    metrics: dict[str, object] = {"traffic": traffic.summary()}
    if scenario.protocol == "raft":
        metrics["elections"] = elections.summary()
    return RunReport(
        seed=scenario.seed,
        protocol=scenario.protocol,
        nodes=scenario.nodes,
        final_time=world.now,
        steps=world.engine.step_index,
        stop_reason=result.reason,
        trace_hash=world.engine.trace_hash,
        state_hash=world.state_hash(),
        violations=tuple(v for c in checkers for v in c.violations),
        metrics=metrics,
    )
