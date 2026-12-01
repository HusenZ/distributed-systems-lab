# Implementation status

**As of 2026-12-01: roughly 35% of the MVP+ roadmap is built.** Everything below the API
line is in place: the deterministic engine, nodes, network, faults, Raft leader election,
safety checking and seed sweeps. There is no server, persistence or UI yet.

Roadmap phases refer to [ARCHITECTURE.md §10](ARCHITECTURE.md#10-phased-implementation-roadmap).

| Phase | Scope | State |
|---|---|---|
| 0 | Tooling, layer contracts, banned-API checks | ✅ Done |
| 1 | Deterministic DES kernel | ✅ Done |
| 2 | Nodes, disk, clocks, network, fault primitives, toy protocols, snapshots | ✅ Done (process-pause fault deferred to phase 9 as planned) |
| 3 | Thin vertical slice: runtime, FastAPI, WebSocket, minimal React UI | ⬜ Not started |
| 4 | Raft leader election + Election Safety | ✅ Done |
| 5 | Log replication, commitment, KV state machine, log invariants | ⬜ Not started (log data structure exists) |
| 6 | Experiment specs, journal, replay, SQLite, sweeps | 🟨 Partial: in-code `Scenario`, headless runner, parallel sweeps, CLI. No YAML specs, journal, replay or SQLite. |
| 7 | Full visualization | ⬜ Not started |
| 8 | Client histories and linearizability checking | ⬜ Not started |
| 9 | PreVote, CheckQuorum, snapshots, membership, time travel, shrinking | ⬜ Not started |

## What exists

```
src/dslab/
  core/          VTime, EventQueue (lazy cancel + compaction), xoshiro256** PRNG with derived
                 streams, Engine (step / run_until / advance_clock / observers), effects,
                 trace records, rolling trace hash, canonical codec
  network/       latency models (constant, uniform, log-normal, Pareto), LinkPolicy
                 (loss, duplication, FIFO), Topology with composable directed partition
                 rules, Network (fixed 4 random draws per message)
  world/         NodeHost (incarnations, lazy-reset timers, crash points), SimulatedDisk,
                 LocalClock (integer drift), primitive fault actions, World (dispatch,
                 effect application, state hash, deep-copy snapshots)
  protocols/     sans-IO ProtocolNode interface; toy ping-pong and flooding broadcast;
                 Raft election (RequestVote with retries, heartbeats, terms, step-down)
                 with 5 planted bugs
  faults/        targets resolved at fire time (current leader, random follower, ...),
                 scheduled faults, seeded nemesis with fast crash-restart cycles and
                 crash points aimed at nodes about to receive a vote request
  verification/  ElectionSafetyChecker, election/traffic metrics, trace collector
  experiments/   Scenario, headless runner, multi-process seed sweeps, trace formatter
  cli.py         dslab run | sweep | bugs
```

## Measured results

All on an 8-core Apple-silicon laptop, Python 3.14.

| Check | Result |
|---|---|
| Fast suite (`make check`): ruff, mypy `--strict`, 3 import-linter contracts, 98 tests | Pass, ~7 s |
| PRNG vs. reference C implementation of SplitMix64 and xoshiro256** | Bit-identical |
| Same seed across processes with `PYTHONHASHSEED` = 0, 1, random (4 scenarios × 2 seeds) | Identical trace and state hashes |
| Snapshot at step 0 / 1 / 300 / 1500, then continue | Identical to uninterrupted run |
| Observers attached vs. not attached | Identical trace hash |
| Correct Raft, 2,000 seeds, hunt nemesis (crash ≤2, partitions, one-way partitions, crash points, 5% loss, 2% dup) | 0 violations |
| Leader recovery after leader crash, 200 seeds, 150–300 ms timeouts | p99 < 1 s (AC-LIVE-1) |
| Single-run throughput, 5-node Raft, checkers on | ~40k steps/s per core |
| Sweep throughput, 8 workers | ~200k steps/s |

**Planted-bug detection, 2,000 seeds, hunt profile:**

| Bug | Seeds that caught it |
|---|---|
| `vote_twice` | 370 |
| `forget_vote_on_restart` | 6 |
| `reply_before_persist` | 1 |
| `count_stale_votes` | 1 |

Every bug is caught (the phase gate passes), and each one is also verified deterministically
at the state-machine level in `tests/unit/test_raft_node.py`. But the last two are caught by
a single seed in 2,000. That gate is fragile: any change to RNG consumption can move the
one detecting seed out of range. See "Known gaps."

## Deviations from the architecture document

- **Generic persistence effects.** `PersistKV`, `PersistLogAppend` and `PersistLogTruncate`
  replace the Raft-specific `PersistHardState`, so the core stays protocol-agnostic.
  `Apply` and `Respond` arrive with phase 5.
- **Floats in the codec.** Encoded exactly with `float.hex()` instead of being rejected.
  They appear in configuration (probabilities), never in time.
- **Vote retries added.** Candidates resend RequestVote to peers that haven't answered,
  every heartbeat interval, as the paper prescribes. This was missing from the design.
- **Sweeps are early.** Parallel sweeps and the CLI exist now (the doc put them in phase 6)
  because they are how phase 4 is verified.
- **`AppendEntriesResponse`** has `match_index` but not yet the conflict hints (phase 5).

## What's left

### Phase 3: thin vertical slice (next recommended)
- `runtime/`: `LiveSession`, `Pacer` (wall↔virtual time, speed, pause/resume/step),
  `CommandInbox` drained at slice boundaries, command `Journal`, server-side projections and
  patches, `Broadcaster` with per-subscriber bounded queues and resync.
- `api/`: FastAPI app factory, REST endpoints (experiments, runs, control, faults, state,
  events), WebSocket protocol (`hello` / `snapshot` / `frame` / `resync_required`),
  Pydantic DTOs, TypeScript type generation.
- `frontend/`: Vite + React + TypeScript, Zustand store, React Flow topology, canvas message
  overlay, play/pause/step/speed, crash/partition buttons.
- Exit: AC-RT-1..5, and a live session's journal replays headless to the same trace hash.

### Phase 5: log replication
- `AppendEntries` with entries, consistency check, conflict truncation (never truncate on a
  matching term), `next_index` backtracking (optionally fast, using conflict term/index).
- Current-term commit rule, leader no-op on election, follower commit = min(leader_commit,
  last new entry).
- `Apply` / `Respond` effects, deterministic KV state machine with client dedup, simulated
  clients (timeouts, retries, leader redirects).
- Observers: Leader Append-Only, Log Matching (prefix hash chains), Leader Completeness,
  State Machine Safety, commit soundness. New planted bugs (`commit_prior_term`,
  `truncate_on_match`, `match_from_next_index`, ...). Scripted Figure 7 and Figure 8
  scenarios.

### Phase 6: experiments and persistence
- Versioned `ExperimentSpec` (Pydantic, YAML/JSON) to replace in-code `Scenario`.
- Input journal, replay with checkpoint state hashes, divergence bisection.
- SQLite (WAL, one writer thread, migrations): experiments, runs, journal, checkpoints,
  violations, metrics, sweeps. Failing-seed reports with one-command replay.

### Phase 7: full visualization
Space-time (Lamport) diagram, side-by-side log inspector, virtualized event timeline,
leaders-by-term and invariant panels, metrics charts, experiment history and run comparison.

### Phase 8: consistency
History recorder (`invoke` / `ok` / `fail` / `info`), Wing–Gong linearizability checker with
per-key decomposition, read paths (log, ReadIndex, lease, follower), clock-drift experiments
that break lease reads.

### Phase 9: advanced
PreVote, CheckQuorum, leadership transfer, log compaction + `InstallSnapshot`, membership
changes, process-pause fault, processing-time and bandwidth models, time-travel scrubbing,
automatic shrinking of failing fault schedules, more protocols.

## Known gaps

1. **Weak detection power for two planted bugs** (1 seed in 2,000). Fix: world-level
   scripted scenarios that construct each failure schedule deterministically, plus a
   nemesis that targets the window between a vote grant and the next election.
2. **No CI configuration.** `make check` and `make test-sim` run locally only.
3. **Benchmarks are not regression-gated** yet (AC-KER-1 numbers are measured, not enforced).
4. **`AppendEntries` with entries raises `NotImplementedError`.** Unreachable today because
   leaders only send heartbeats, but it marks the phase 5 boundary.
5. **The targeted nemesis selects messages by type name** (`"RequestVote"`). This works,
   but it's a stringly-typed coupling to the protocol.
