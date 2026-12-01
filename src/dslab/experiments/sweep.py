"""Run one scenario over many seeds, in parallel worker processes.

Each run is fully isolated (its own process task, its own World), so parallelism cannot
affect results: a seed's outcome is the same whether it runs alone or in a sweep.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass

from dslab.experiments.runner import RunReport, run
from dslab.experiments.scenario import Scenario


@dataclass(frozen=True)
class SweepReport:
    scenario: Scenario
    reports: tuple[RunReport, ...]

    @property
    def failing(self) -> tuple[RunReport, ...]:
        return tuple(r for r in self.reports if not r.ok)

    @property
    def total_steps(self) -> int:
        return sum(r.steps for r in self.reports)


def _run_seed(args: tuple[Scenario, int]) -> RunReport:
    scenario, seed = args
    return run(scenario.with_seed(seed))


def sweep(
    scenario: Scenario,
    seeds: Sequence[int],
    *,
    workers: int | None = None,
    on_result: Callable[[RunReport], None] | None = None,
) -> SweepReport:
    workers = workers if workers is not None else (os.cpu_count() or 1)
    jobs = [(scenario, seed) for seed in seeds]
    reports: list[RunReport] = []
    if workers <= 1 or len(jobs) <= 1:
        for job in jobs:
            report = _run_seed(job)
            reports.append(report)
            if on_result:
                on_result(report)
    else:
        chunk = max(1, len(jobs) // (workers * 8))
        with ProcessPoolExecutor(max_workers=workers) as pool:
            for report in pool.map(_run_seed, jobs, chunksize=chunk):
                reports.append(report)
                if on_result:
                    on_result(report)
    return SweepReport(scenario, tuple(reports))
