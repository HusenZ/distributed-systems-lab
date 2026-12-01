"""Command-line entry points.

    dslab run    --protocol raft --nodes 5 --seed 7 --duration 10s --nemesis --trace
    dslab sweep  --seeds 0:500 --nemesis --bug vote_twice
    dslab bugs
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Sequence

from dslab.core.engine import TiePolicy
from dslab.core.trace import RecordKind
from dslab.core.vtime import format_vtime, ms, parse_duration
from dslab.experiments.format import format_record
from dslab.experiments.runner import RunReport, run
from dslab.experiments.scenario import PROTOCOLS, Scenario
from dslab.experiments.sweep import sweep
from dslab.faults.nemesis import NemesisConfig
from dslab.faults.schedule import Crash, HealAllPartitions, Isolate, Restart, ScheduledFault
from dslab.faults.targets import AllDown, CurrentLeader
from dslab.network.latency import Constant, LogNormal
from dslab.network.policy import LinkPolicy
from dslab.protocols.raft import KNOWN_BUGS, RaftConfig
from dslab.verification.observer import TraceCollector


def _seed_range(text: str) -> range:
    if ":" in text:
        a, b = text.split(":", 1)
        return range(int(a), int(b))
    return range(int(text))


def _add_scenario_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--protocol", choices=PROTOCOLS, default="raft")
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--duration", type=parse_duration, default=parse_duration("10s"))
    p.add_argument("--latency-ms", type=float, default=5.0, help="median one-way latency")
    p.add_argument("--jitter", type=float, default=0.5, help="log-normal sigma (0 = constant)")
    p.add_argument("--drop", type=float, default=0.0, help="per-message loss probability")
    p.add_argument("--dup", type=float, default=0.0, help="per-message duplication probability")
    p.add_argument("--fifo", action="store_true", help="TCP-like ordered links")
    p.add_argument("--perturb", action="store_true",
                   help="seeded-random order for simultaneous events")
    p.add_argument("--drift-ppm", type=int, default=0, help="max per-node clock drift")
    p.add_argument("--bug", action="append", default=[], choices=sorted(KNOWN_BUGS),
                   help="enable a planted Raft bug (repeatable)")
    p.add_argument("--nemesis", action="store_true", help="random crashes and partitions")
    p.add_argument("--max-down", type=int, default=1, help="nemesis cap on crashed nodes")
    p.add_argument("--nemesis-interval", type=parse_duration, default=parse_duration("400ms"))
    p.add_argument("--hunt", action="store_true",
                   help="bug-hunting nemesis: fast crash-restart cycles, crash points aimed at "
                        "nodes about to receive RequestVote, 100ms mean interval")
    p.add_argument("--crash-leader-at", type=parse_duration)
    p.add_argument("--isolate-leader-at", type=parse_duration)
    p.add_argument("--heal-at", type=parse_duration)
    p.add_argument("--restart-at", type=parse_duration, help="restart every crashed node")
    p.add_argument("--keep-going", action="store_true", help="do not stop at the first violation")


def _scenario(args: argparse.Namespace, seed: int) -> Scenario:
    latency_us = ms(args.latency_ms)
    latency = (LogNormal(latency_us, args.jitter, cap=40 * latency_us) if args.jitter > 0
               else Constant(latency_us))
    faults: list[ScheduledFault] = []
    if args.crash_leader_at is not None:
        faults.append(ScheduledFault(args.crash_leader_at, Crash(CurrentLeader())))
    if args.isolate_leader_at is not None:
        faults.append(ScheduledFault(args.isolate_leader_at, Isolate("cli-isolate",
                                                                     CurrentLeader())))
    if args.heal_at is not None:
        faults.append(ScheduledFault(args.heal_at, HealAllPartitions()))
    if args.restart_at is not None:
        faults.append(ScheduledFault(args.restart_at, Restart(AllDown())))
    nemesis = None
    stop_at = max(0, args.duration - parse_duration("3s")) or None
    if args.hunt:
        nemesis = NemesisConfig(mean_interval=ms(100), max_down=args.max_down, stop_at=stop_at,
                                weight_targeted_crash_point=6, restart_delay_max=ms(30))
    elif args.nemesis:
        nemesis = NemesisConfig(mean_interval=args.nemesis_interval, max_down=args.max_down,
                                stop_at=stop_at)
    return Scenario(
        protocol=args.protocol,
        nodes=args.nodes,
        seed=seed,
        duration=args.duration,
        link=LinkPolicy(latency=latency, drop_prob=args.drop, dup_prob=args.dup, fifo=args.fifo),
        tie_policy=TiePolicy.PERTURB if args.perturb else TiePolicy.FIFO,
        max_clock_drift_ppm=args.drift_ppm,
        raft=RaftConfig(bugs=frozenset(args.bug)),
        faults=tuple(faults),
        nemesis=nemesis,
        stop_on_violation=not args.keep_going,
    )


def _print_report(report: RunReport) -> None:
    print(f"seed            {report.seed}")
    print(f"protocol        {report.protocol} ({report.nodes} nodes)")
    print(f"virtual time    {format_vtime(report.final_time)}  ({report.stop_reason})")
    print(f"steps           {report.steps}")
    print(f"trace hash      {report.trace_hash}")
    print(f"state hash      {report.state_hash}")
    for name, values in report.metrics.items():
        print(f"{name:<15} {json.dumps(values, default=str)}")
    if report.violations:
        print(f"VIOLATIONS      {len(report.violations)}")
        for v in report.violations:
            print(f"  [{v.invariant}] step {v.step} at {format_vtime(v.time)}: {v.message}")
    else:
        print("violations      none")


def cmd_run(args: argparse.Namespace) -> int:
    scenario = _scenario(args, args.seed)
    collector = TraceCollector(limit=args.trace_limit) if args.trace else None
    started = time.perf_counter()
    report = run(scenario, extra_observers=[collector] if collector else [])
    elapsed = time.perf_counter() - started
    if collector is not None:
        kinds = {RecordKind(k) for k in args.trace_kinds.split(",")} if args.trace_kinds else None
        for r in collector.records:
            if kinds is None or r.kind in kinds:
                print(format_record(r))
        print()
    _print_report(report)
    print(f"wall time       {elapsed:.2f}s ({report.steps / max(elapsed, 1e-9):,.0f} steps/s)")
    return 0 if report.ok else 1


def cmd_sweep(args: argparse.Namespace) -> int:
    seeds = _seed_range(args.seeds)
    scenario = _scenario(args, seeds.start)
    started = time.perf_counter()
    done = 0

    def progress(r: RunReport) -> None:
        nonlocal done
        done += 1
        if not r.ok:
            print(f"  seed {r.seed}: {r.violations[0].message} "
                  f"(step {r.violations[0].step}, {format_vtime(r.violations[0].time)})")

    result = sweep(scenario, list(seeds), workers=args.workers, on_result=progress)
    elapsed = time.perf_counter() - started
    failing = result.failing
    print(f"seeds           {len(seeds)} ({seeds.start}..{seeds.stop - 1})")
    print(f"failing seeds   {len(failing)}")
    print(f"total steps     {result.total_steps:,}")
    rate = result.total_steps / max(elapsed, 1e-9)
    print(f"wall time       {elapsed:.1f}s ({rate:,.0f} steps/s)")
    if failing:
        first = failing[0]
        print(f"reproduce with  dslab run --seed {first.seed} <same options> --trace")
    return 1 if failing else 0


def cmd_bugs(_: argparse.Namespace) -> int:
    for name, description in KNOWN_BUGS.items():
        print(f"{name:<24} {description}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dslab", description="Distributed Systems Laboratory")
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="run one seed and print a report")
    _add_scenario_args(p_run)
    p_run.add_argument("--seed", type=int, default=0)
    p_run.add_argument("--trace", action="store_true", help="print the trace")
    p_run.add_argument("--trace-limit", type=int, default=None, help="only the last N records")
    p_run.add_argument("--trace-kinds", default="",
                       help="comma-separated record kinds, e.g. annotate,crash,partition")
    p_run.set_defaults(func=cmd_run)

    p_sweep = sub.add_parser("sweep", help="run many seeds and report failures")
    _add_scenario_args(p_sweep)
    p_sweep.add_argument("--seeds", default="0:100", help="A:B (half-open) or N")
    p_sweep.add_argument("--workers", type=int, default=None)
    p_sweep.set_defaults(func=cmd_sweep)

    p_bugs = sub.add_parser("bugs", help="list planted Raft bugs")
    p_bugs.set_defaults(func=cmd_bugs)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    code: int = args.func(args)
    return code


if __name__ == "__main__":
    sys.exit(main())
