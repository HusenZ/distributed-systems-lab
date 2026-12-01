# Distributed Systems Laboratory: Architecture Proposal

**Status:** Approved 2026-12-01. Implementation in progress; see [STATUS.md](STATUS.md).
**Date:** 2026-12-01
**Working name:** `dslab`

---

## Contents

0. [Key decisions at a glance](#0-key-decisions-at-a-glance)
1. [Critical review of the brief](#1-critical-review-of-the-brief)
2. [System architecture](#2-system-architecture)
3. [Project directory structure](#3-project-directory-structure)
4. [Module responsibilities](#4-module-responsibilities)
5. [Simulation engine internal design](#5-simulation-engine-internal-design)
6. [Event lifecycle and execution model](#6-event-lifecycle-and-execution-model)
7. [Node, network and Raft data models](#7-node-network-and-raft-data-models)
8. [API and WebSocket architecture](#8-api-and-websocket-architecture)
9. [Persistence model](#9-persistence-model)
10. [Phased implementation roadmap](#10-phased-implementation-roadmap)
11. [Testing strategy and acceptance criteria](#11-testing-strategy-and-acceptance-criteria)
12. [Risk register: determinism, races, consistency, scalability](#12-risk-register)
13. [Decisions requiring your approval](#13-decisions-requiring-your-approval)

---

## 0. Key decisions at a glance

1. **The simulation core is synchronous, single-threaded and deterministic.** It never
   sleeps, never reads the wall clock, and never touches asyncio, sockets or SQLite.
   asyncio exists only in the `runtime/` and `api/` layers.
2. **Protocols are "sans-IO" state machines.** A Raft node cannot send a message or set a
   timer. It receives an input (message, timer, client request) and *returns effects*
   (`Send`, `SetTimer`, `Persist`, …) which its host applies. This is the structure of
   etcd/raft (`Step` / `Ready`) and is what makes crash/restart, replay, snapshotting and
   randomized testing tractable.
3. **Determinism is a contract enforced by tooling, not good intentions.** Integer virtual
   time, a total event order `(time, tiebreak, seq)`, independent PRNG streams derived from
   one root seed, banned APIs in the core, and a cross-process trace-hash test that runs with
   different `PYTHONHASHSEED` values.
4. **Interactive runs stay reproducible through an input journal.** Every external command
   that affects the simulation (crash n3, partition, client write) is recorded with the
   exact step at which it was applied. `(spec, seed, journal, code version)` gives an
   identical trace, bit for bit.
5. **The journal, not the trace, is the source of truth in SQLite.** Full traces are derived,
   cacheable data. Periodic state hashes detect replay divergence.
6. **Correctness is checked by independent observers** that have a god's-eye view the nodes
   do not: the five Raft safety properties (Figure 3 of the Raft paper), and later
   linearizability of client histories. **Planted bugs** prove the checkers can find real
   violations.
7. **The UI shows each node's *beliefs*, not a global truth.** "The leader" is not a fact in
   a distributed system. "n3 believes it is leader of term 7 while n1 still believes it is
   leader of term 6" is a fact, it's legal Raft, and users should see it.

---

## 1. Critical review of the brief

The brief is strong. These are the places where building it literally would produce a
weaker or less honest system.

| The brief says | Problem | Proposal |
|---|---|---|
| asyncio in the backend | If node logic runs as coroutines on the asyncio loop, ordering depends on loop internals, a crash means cancelling tasks mid-`await` (leaving half-updated state), and a CPU-bound simulation starves the HTTP server. | asyncio only in `runtime/` and `api/`. The core is a plain synchronous discrete-event simulator (DES). |
| "Configurable simulation speed" as an engine feature | A DES has no speed. Speed describes how a viewer consumes it. | The engine exposes `step()` and `run_until(vt)`. A `Pacer` in the runtime maps wall time to virtual time. |
| Each node has "term and voting information" | Terms and votes are Raft concepts. A generic node that knows about terms can't host other protocols, and the layer boundary blurs. | A generic `NodeHost` (id, status, incarnation, disk, timers, clock) wraps a `Protocol` instance. Raft state lives inside the protocol. |
| "Persistent simulated state" and "SQLite for persistence" | These are two different things and easy to conflate. | Node durability is a `SimulatedDisk` held in memory as part of the world state. SQLite stores experiment records. A simulated node never touches SQLite. |
| "Message queues" | In a DES the event heap already is the network queue. A per-node inbox only means something if processing takes time. | Early phases use zero-time handlers and no inbox. Later, an optional per-node processing-time model creates a real inbound queue, which enables overload and gray-failure experiments. |
| "Out-of-order delivery scenarios" | Reordering falls out of random per-message latency on its own. The interesting knob is the opposite one. | Links are non-FIFO by default (UDP-like). `fifo: true` per link models TCP-like ordering. Duplication is a separate, explicit knob. |
| "Leader identification" in the UI | Two nodes can believe they are leader at the same time in different terms. That is legal and instructive. | Per-node role and term in the topology. An observer panel shows "leaders by term" and raises an alarm only on a real Election Safety violation (two leaders in the *same* term). |
| "Random node crashes" | If "random" isn't seeded and recorded, a failing experiment can't be reproduced. | The fault injector draws from its own PRNG stream, and every fault is either derived from the spec or journaled. |
| SQLite for experiment persistence | Storing every event of every run is the obvious approach and becomes the dominant bottleneck (see §12.4). | Store spec, seed, journal and checkpoints. Trace rows are an optional cache. |
| Pydantic throughout | Validating every simulated message with Pydantic costs time in the hottest loop and ties the core to a serialization library. | `@dataclass(slots=True, frozen=True)` in the core. Pydantic at the edges: experiment specs, API DTOs, WebSocket protocol. |
| React Flow for message propagation | React Flow is built for graphs, not for hundreds of moving particles. Animating messages as React Flow nodes re-renders the graph on every frame. | React Flow for topology. A separate canvas overlay animates in-flight messages. A **space-time (Lamport) diagram** becomes a first-class view, since it's the canonical way to visualize message passing. |

### 1.1 The fault model must be explicit

A simulator is only credible if it states what failures the simulated system is assumed to
tolerate, and labels everything else as "assumption-violating."

- **In scope (Raft is designed to tolerate these):** crash-recovery with a durable disk;
  message loss, duplication, reordering and arbitrary delay; network partitions, including
  asymmetric (one-way) ones; process pauses; clock *rate* drift affecting timers.
- **Out of scope initially:** Byzantine behaviour, message corruption, disk corruption, lost
  fsyncs. These are worth adding later as explicitly *assumption-violating* fault modes.
  Watching Raft break when its assumptions are violated is one of the most instructive
  experiments the platform can offer, but it must be labelled as such so nobody concludes
  "Raft is broken."

### 1.2 "No god's-eye view" for nodes

Most "distributed systems visualizers" quietly cheat: the leader reads follower state
directly, or nodes check a global clock. Here a protocol instance can only see:

- its own state,
- the messages delivered to it,
- its own local clock, which drifts, and its own timers,
- its own PRNG stream.

The interface enforces this (§7.3). Observers, the fault injector and the UI *do* get a
god's-eye view, and they are read-only with respect to the simulation.

---

## 2. System architecture

```
┌──────────────────────────────── Browser (React + TypeScript + Vite) ───────────────────────────────┐
│ Topology (React Flow) │ Message overlay (canvas) │ Space-time diagram │ Log inspector │ Timeline │ │
│ Controls │ Experiments │ Invariants panel                                                          │
│                         Zustand store (normalized view model, bounded buffers)                     │
└───────────────▲─────────────────────────────────────────────────────────────────▲──────────────────┘
                │ REST: commands and queries                                       │ WebSocket: snapshot + frames
┌───────────────┴──────────────────────────────── api/ (FastAPI) ─────────────────┴──────────────────┐
│ routes/experiments   routes/runs   routes/sweeps   ws/stream (per-subscriber bounded queue)         │
│ DTOs (Pydantic) — no simulation logic here                                                          │
└───────────────▲─────────────────────────────────────────────────────────────────▲──────────────────┘
                │ calls                                                             │ subscribes
┌───────────────┴──────────────────── runtime/  (the ONLY layer that knows the wall clock) ──────────┐
│ SessionManager ──▶ LiveSession = World + CommandInbox + Pacer + Journal + Broadcaster              │
│ SweepExecutor (ProcessPoolExecutor) for headless seed sweeps                                       │
└───────────────▲──────────────────────────────────────────────▲─────────────────────────────────────┘
                │ step() / run_until()                          │ batched records
┌───────────────┴────────────── experiments/ ──────────────┐    ┌────────── persistence/ ─────────────┐
│ ExperimentSpec · build_world() · HeadlessRunner ·        │───▶│ SQLite (WAL) · one writer thread ·  │
│ Journal · Replay · divergence detection                  │    │ repositories · migrations           │
└───────────────▲──────────────────────────────────────────┘    └─────────────────────────────────────┘
                │ assembles
┌───────────────┴──────────────────── SIMULATION CORE (synchronous, deterministic) ──────────────────┐
│ world/         World · NodeHost · SimulatedDisk · LocalClock                                        │
│ network/       Network · Topology · PartitionRule · LinkPolicy · LatencyModel                       │
│ faults/        FaultAction · FaultSchedule · Nemesis      workload/  Clients · OpGenerators         │
│ verification/  Invariant observers · HistoryRecorder · Linearizability · Metrics                    │
│ core/          Engine · EventQueue · VTime · Rng streams · Effects · Trace · Snapshot · Codec        │
└───────────────▲─────────────────────────────────────────────────────────────────────────────────────┘
                │ implements the Protocol interface (sans-IO)
┌───────────────┴──────────────────────── protocols/ ──────────────────────────────────┐
│ base.Protocol · toy/ (ping, flood broadcast) · raft/ · statemachine/kv               │
│ Imports ONLY core.types and core.effects. Never engine, network, world or asyncio.   │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Layer dependency rules

These are enforced mechanically with `import-linter` contracts and an AST-based test (§11).

```
protocols  ──▶ core.types, core.effects                (nothing else)
core       ──▶ (stdlib only, minus banned modules)
network    ──▶ core
world      ──▶ core, network, protocols.base
faults, workload, verification ──▶ world, network, core
experiments ──▶ all of the above
persistence ──▶ experiments (DTOs only)
runtime    ──▶ experiments, persistence               (asyncio allowed here)
api        ──▶ runtime, persistence                   (FastAPI allowed here)
```

These modules are **banned** in `core`, `protocols`, `network`, `world`, `faults`, `workload`
and `verification`: `asyncio`, `threading`, `time`, `datetime`, `random`, `uuid`, `secrets`,
`os.urandom`, `sqlite3`, `fastapi`, `pydantic`. Calls to the builtin `hash()` are banned too,
because string hashing is randomized per process.

### 2.2 Process and thread model

| Unit | Runs | Why |
|---|---|---|
| Main process, one asyncio loop (uvicorn) | API, WebSocket fan-out, LiveSessions (time-sliced) | Simple, no cross-thread mutation of worlds |
| One SQLite writer thread | All writes, batched | SQLite allows one writer, and `sqlite3` calls are blocking |
| `ProcessPoolExecutor` | Headless sweeps, one run per task | CPU parallelism past the GIL, full isolation per run |

Each LiveSession owns its `World` exclusively. Sessions share nothing mutable. The
`SessionBackend` interface keeps the door open to running each live session in its own
process later (true multi-core, crash isolation) without touching the API layer. Starting
in-process is a deliberate simplicity choice. See risk R-SC3.

### 2.3 Deployment (local-first)

- `dslab serve` runs one process that serves the API, the WebSockets and the built frontend
  (`frontend/dist`) as static files. No Docker, no external services.
- In development, the Vite dev server proxies `/api` and `/ws` to uvicorn.
- `dslab run`, `dslab sweep` and `dslab replay` are headless CLI entry points that need no
  server.
- An internet connection is needed only once, to install dependencies. Runtime is fully
  offline.

---

## 3. Project directory structure

```
Distributed_systems/
├── pyproject.toml                 # deps, ruff, mypy (strict), pytest, import-linter config
├── Makefile                       # check, test, test-sim, sweep-nightly, gen-types, serve
├── README.md
├── docs/
│   ├── ARCHITECTURE.md            # this document
│   ├── adr/                       # architecture decision records, one per major decision
│   └── fault-model.md
├── specs/                         # example experiment specs (YAML)
│   ├── leader-crash.yaml
│   ├── asymmetric-partition.yaml
│   └── figure8.yaml
├── src/dslab/
│   ├── cli.py                     # dslab run | sweep | replay | serve   (argparse)
│   ├── core/                      # pure DES kernel: no I/O, no asyncio, no wall clock
│   │   ├── types.py               # VTime, NodeId, MessageId, StepIndex (NewTypes)
│   │   ├── vtime.py               # µs integer time, us()/ms()/s() helpers
│   │   ├── events.py              # ScheduledEvent, EventKind, EventHandle
│   │   ├── queue.py               # EventQueue: heap, lazy cancellation, compaction
│   │   ├── rng.py                 # SplitMix64 seed derivation, PCG32/xoshiro256** streams
│   │   ├── effects.py             # Send, SetTimer, CancelTimer, Persist*, Apply, Respond, Annotate
│   │   ├── engine.py              # Engine: step, run_until, advance_clock, observers
│   │   ├── trace.py               # TraceRecord types, rolling trace hash
│   │   ├── codec.py               # canonical deterministic encoding (for hashes/snapshots)
│   │   └── snapshot.py            # WorldState capture/restore, state hashing
│   ├── protocols/
│   │   ├── base.py                # Protocol ABC, NodeContext, NodeView
│   │   ├── toy/                   # ping-pong, flooding broadcast: used to validate the kernel
│   │   ├── raft/
│   │   │   ├── config.py          # timeouts, feature flags, planted-bug flags
│   │   │   ├── messages.py        # RequestVote(+Resp), AppendEntries(+Resp)
│   │   │   ├── log.py             # RaftLog: term_at, match, truncate_from, append
│   │   │   ├── state.py           # HardState, RaftVolatile, LeaderState
│   │   │   ├── node.py            # RaftNode: the state machine (on_message/on_timer/...)
│   │   │   └── reads.py           # (phase 8) log reads, ReadIndex, lease reads
│   │   └── statemachine/
│   │       └── kv.py              # deterministic KV + client dedup table
│   ├── world/
│   │   ├── node_host.py           # NodeHost: status, incarnation, timers, effect application
│   │   ├── disk.py                # SimulatedDisk: durable ops, (later) fsync model
│   │   ├── clock.py               # LocalClock: drift_ppm, offset
│   │   └── world.py               # World: wires engine + network + hosts, dispatch table
│   ├── network/
│   │   ├── envelope.py            # Envelope
│   │   ├── latency.py             # Constant, Uniform, LogNormal, Pareto (quantized to µs)
│   │   ├── policy.py              # LinkPolicy
│   │   ├── topology.py            # Topology, PartitionRule (directed, composable)
│   │   └── network.py             # submit() -> drop/dup/delay -> schedule DELIVER
│   ├── faults/
│   │   ├── actions.py             # Crash, Restart, Pause, Partition, Heal, SetLinkPolicy, SetDrift
│   │   ├── targets.py             # static (n3) or predicate (current-leader, random-follower)
│   │   ├── schedule.py            # declarative time- and predicate-triggered faults
│   │   └── nemesis.py             # seeded random fault generator with safety caps
│   ├── workload/
│   │   ├── client.py              # simulated client: sessions, retries, timeouts, redirects
│   │   └── generators.py          # op mixes (put/get/append/cas), key distributions
│   ├── verification/
│   │   ├── observer.py            # Observer protocol (read-only)
│   │   ├── raft_invariants.py     # 5 Raft safety properties + commit soundness
│   │   ├── history.py             # invoke/ok/fail/info client history
│   │   ├── linearizability.py     # Wing–Gong + P-compositionality (phase 8)
│   │   └── metrics.py             # time-to-leader, commit latency, availability, msg counts
│   ├── experiments/
│   │   ├── spec.py                # ExperimentSpec (Pydantic), versioned
│   │   ├── build.py               # spec + seed -> World
│   │   ├── journal.py             # JournalEntry, Journal
│   │   ├── runner.py              # HeadlessRunner: run to stop condition
│   │   ├── replay.py              # journal replay + checkpoint hash comparison
│   │   └── sweep.py               # seed ranges, result aggregation, failing-seed reports
│   ├── persistence/
│   │   ├── db.py                  # connections, WAL, pragmas
│   │   ├── migrations/            # 0001_init.sql, ...
│   │   ├── repositories.py
│   │   └── writer.py              # single background writer thread, batched transactions
│   ├── runtime/                   # the bridge between the sim and asyncio
│   │   ├── session.py             # LiveSession
│   │   ├── pacer.py               # virtual <-> wall time mapping
│   │   ├── inbox.py               # CommandInbox, command futures
│   │   ├── projection.py          # world -> UI view model, diffs into patches
│   │   ├── broadcaster.py         # frame building, serialize-once fan-out, backpressure
│   │   └── manager.py             # session registry, lifecycle, shutdown
│   └── api/
│       ├── app.py                 # create_app(settings) factory, no module-level state
│       ├── deps.py
│       ├── dto/                   # request/response models (separate from domain types)
│       ├── routes/                # experiments.py, runs.py, sweeps.py
│       └── ws/                    # protocol.py (discriminated unions), stream.py
├── tests/
│   ├── unit/                      # mirrors src/ layout
│   ├── property/                  # Hypothesis
│   ├── scenarios/                 # scripted: Raft Figure 7, Figure 8, split vote, ...
│   ├── simulation/                # seed sweeps with nemesis + invariants
│   ├── planted_bugs/              # each bug flag must be detected
│   ├── determinism/               # cross-process hashes, snapshot round-trips, observer neutrality
│   ├── api/                       # REST + WS protocol (httpx, TestClient)
│   ├── architecture/              # banned-import AST test
│   └── benchmarks/                # pytest-benchmark, regression-gated
└── frontend/
    ├── package.json, vite.config.ts, tsconfig.json
    └── src/
        ├── api/                   # rest.ts, ws.ts, generated/ (types from OpenAPI + JSON Schema)
        ├── store/                 # zustand slices: session, nodes, links, inflight, timeline, logs
        ├── features/
        │   ├── topology/          # React Flow graph + canvas message overlay
        │   ├── spacetime/         # Lamport diagram
        │   ├── logs/              # side-by-side log inspector
        │   ├── timeline/          # virtualized event list
        │   ├── controls/          # play/pause/step/speed/faults
        │   ├── invariants/
        │   └── experiments/       # history, compare runs
        └── lib/                   # display clock, interpolation, ring buffer
```

---

## 4. Module responsibilities

| Module | Responsible for | Must NOT |
|---|---|---|
| `core` | Virtual time, total event ordering, scheduling and cancellation, PRNG streams, effect vocabulary, trace records, canonical encoding, snapshot/hash primitives | Know about Raft, networks, asyncio, wall time, persistence |
| `protocols.base` | The contract between a protocol and its host: inputs in, effects out, read-only context, `view()` for observers | Expose anything that lets a node reach other nodes or global time |
| `protocols.raft` | Raft exactly per the extended paper's Figure 2, plus dissertation extensions behind flags | Read global state, send directly, sleep, use the global RNG |
| `protocols.statemachine` | Deterministic replicated state machine (KV) and client-session dedup | Depend on node identity or time |
| `world` | Node lifecycle (UP/DOWN/PAUSED, incarnations), applying effects in order, timers (with drift), simulated disk, dispatching events to hosts | Decide message fate (that's the network's job) |
| `network` | Message fate: loss, duplication, latency, FIFO, partitions checked at send and at delivery | Inspect payload semantics (except size) |
| `faults` | Turning specs/journal/nemesis into scheduled fault events, resolving predicate targets ("current leader") at fire time | Act outside the event queue (no direct mutation from outside a step) |
| `workload` | Simulated clients: request generation, timeouts, retries, leader redirects, recording history | Bypass the network to talk to nodes |
| `verification` | Read-only checking of safety invariants, linearizability, metrics | Schedule events, consume any PRNG stream, mutate the world |
| `experiments` | Declarative specs, building worlds, headless runs, journals, replay, sweeps | Know about HTTP or WebSockets |
| `persistence` | SQLite schema, migrations, batched writes, queries | Be called from inside a simulation step |
| `runtime` | Pacing, the command inbox, slice scheduling on the asyncio loop, projections, broadcasting, session lifecycle | Contain protocol logic |
| `api` | HTTP/WS transport, validation, DTO mapping | Mutate a World directly. Everything goes through the inbox. |
| `frontend` | Rendering the projection, display clock interpolation, user commands | Re-derive protocol state from raw events (the server owns projections) |

---

## 5. Simulation engine internal design

### 5.1 Virtual time

- `VTime = NewType("VTime", int)` in **integer microseconds**. Never floats: float accumulation
  makes equality comparisons fragile and ordering platform-sensitive.
- µs is fine-grained enough for ms-scale network latencies and keeps UI numbers readable.
  Exact ties are broken by the queue key (§5.2), not by finer resolution.
- The engine's `now` only moves forward: `assert event.time >= now` on every dispatch.

### 5.2 Scheduled events and the total order

```python
@dataclass(slots=True)
class ScheduledEvent:
    time: VTime
    tiebreak: int          # 0 in FIFO mode; drawn from the "tiebreak" stream in perturb mode
    seq: int               # global counter, assigned at schedule time, unique
    kind: EventKind        # DELIVER | TIMER | FAULT | CLIENT | CONTROL
    target: NodeId | None
    payload: object        # Envelope | TimerFire | FaultAction | ClientOp | ControlOp
    cancelled: bool = False
```

Heap entries are `(time, tiebreak, seq, event)` tuples. Because `seq` is unique, tuple
comparison never reaches the event object. That avoids both `TypeError` and accidental
ordering by object identity.

**Same-time ordering policy:**

- **FIFO (default):** `tiebreak = 0`, so simultaneous events run in scheduling order.
  Deterministic, but it's one particular interleaving.
- **Perturb:** `tiebreak` is drawn at scheduling time from a dedicated PRNG stream.
  Different seeds explore different interleavings of simultaneous events, and the run stays
  reproducible. This matters more than it looks: random latencies rarely collide, but
  fixed-period heartbeat timers on different nodes align constantly.

### 5.3 Event queue

- Binary heap (`heapq`). Push and pop are O(log n).
- **Lazy cancellation:** `cancel(handle)` sets `cancelled = True` in O(1). Pop skips cancelled
  entries. When cancelled entries exceed 50% of the heap, the heap is rebuilt (compaction).
- **Lazy timer reset.** Followers reset their election timer on every heartbeat. A naive
  cancel-and-reschedule creates one dead heap entry per heartbeat per follower. Instead a
  timer handle stores its current `deadline`. Resetting only updates the deadline. When the
  stale heap entry fires, the host sees `now < deadline` and reschedules once for the real
  deadline. Heap churn drops from O(heartbeats) to O(actual expirations).

### 5.4 Randomness

- One **root seed** (u64) per run.
- **Stream derivation:** `derive(root, *path) = first 8 bytes of blake2b(root ‖ path)`.
  Streams: `network`, `faults`, `nemesis`, `workload/<client>`, `node/<id>/<incarnation>`,
  `tiebreak`.
- **Stream isolation:** adding a workload client must not change any network delay. Each
  component draws only from its own stream.
- **Our own PRNG** (PCG32 or xoshiro256**, about 30 lines, with known-answer tests) instead of
  `random.Random`. Two reasons:
  1. CPython only guarantees that `random()` is reproducible across versions. `randrange`,
     `choice`, `shuffle` and `gauss` have changed between versions and may again.
  2. State is a few integers, so snapshotting and restoring it is trivial.
- **Fixed draws per message.** The network always draws the same number of values per
  message (drop roll, latency roll, dup roll, dup latency) whether or not they're used.
  Changing `drop_prob` from 1% to 2% then changes which messages drop without shifting every
  later latency sample. That makes "same seed, one parameter changed" comparisons meaningful.

### 5.5 Engine API

```python
class Engine:
    now: VTime
    step_index: int

    def schedule(self, at: VTime, kind: EventKind, target: NodeId | None, payload: object) -> EventHandle
    def cancel(self, handle: EventHandle) -> None
    def step(self) -> StepRecord | None                     # exactly one non-cancelled event
    def run_until(self, t: VTime, *, max_steps: int | None = None,
                  stop: StopCondition | None = None) -> RunOutcome   # inclusive of t; sets now = t
    def advance_clock(self, t: VTime) -> None               # asserts no pending event < t
    def peek_time(self) -> VTime | None
    def add_observer(self, obs: Observer) -> None
```

The engine is protocol-agnostic. `World` registers one handler per `EventKind`.

### 5.6 Step algorithm

```
step():
    loop:
        if heap empty: return None
        (t, _, seq, ev) = heappop(heap)
        if ev.cancelled: continue
        assert t >= now
        now = t
        step_index += 1
        ctx = StepContext(step_index, now, cause=ev)
        records = dispatch[ev.kind](ev, ctx)        # World: validity checks -> protocol -> apply effects
        for obs in observers: obs.on_step(ctx, records, world_view)   # read-only
        trace_hash.update(canonical(records))
        return StepRecord(ctx, records)
```

`World.dispatch(DELIVER)` looks like this:

```
host = hosts[env.dst]
if host.status is DOWN:                        record DROP(dst_down);            return
if host.status is PAUSED:                      host.pending_inbox.append(env);   return
if net.check_at_delivery and not link_up(src,dst): record DROP(partition_in_flight); return
effects = host.protocol.on_message(env.src, env.payload, host.ctx)
host.apply(effects, ctx)                       # in emission order (§6.4)
```

### 5.7 Observers

- They receive `StepRecord`s and a read-only `WorldView`.
- They **must not** schedule events, consume any PRNG stream, or mutate anything. An
  observer that drew one random number would silently change the run being observed.
- This is checked by test: the trace hash is identical with all observers attached and with
  none attached (AC-DET-4).

### 5.8 Snapshots and state hashing

- `World.capture() -> WorldState` is plain data: each host's status, incarnation, disk,
  protocol state and timer deadlines; topology and partition rules; the full pending heap
  (in-flight messages *are* heap entries); every PRNG state; engine counters.
- Protocol state must therefore be explicit dataclasses, never closures or generators.
  This is another reason to avoid coroutine-based protocols.
- `codec.canonical()` gives a deterministic byte encoding: sorted keys, no floats in hashed
  state, explicit type tags. `blake2b` of that encoding is the **state hash**.
- Checkpoints every N steps (default 10,000) store the state hash and optionally the full
  snapshot. They serve replay-divergence detection and, later, time-travel scrubbing.

### 5.9 Stop conditions

Virtual duration, step count, predicate (for example "a leader exists and has committed
index ≥ 100"), first invariant violation (the default for sweeps), or the event queue
running dry.

---

## 6. Event lifecycle and execution model

### 6.1 Lifecycle

```
 source: effect | spec fault schedule | journal command | workload generator | nemesis
            │
            ▼
      [CREATED] ── schedule(at ≥ now) ──▶ [PENDING in heap] ── cancel() ──▶ [CANCELLED]
                                                │                           (skipped on pop)
                                                │ pop (min key)
                                                ▼
                                          [DISPATCHED]   now := time; step_index += 1
                                                │
                                   validity checks: target up? timer incarnation current?
                                   timer deadline reached? link up at delivery?
                                  ┌─────────────┴──────────────┐
                                  ▼                            ▼
                    [DISCARDED(reason)]               [HANDLED] protocol returns effects
                    dst_down, stale_timer,                     │
                    partition_in_flight,                       ▼
                    deadline_moved                   [EFFECTS APPLIED] strictly in the order
                                  │                  the protocol emitted them. A correct
                                  │                  protocol emits Persist before any Send
                                  │                  that depends on it (§6.4 crash points).
                                  └──────────────┬─────────────┘
                                                 ▼
                                [RECORDED] StepRecord → observers → trace hash
                                           → (runtime) projection, broadcast, persistence
```

A discarded event is still a step and is still recorded. "Message dropped because n3 was
down" is a first-class fact that the UI and the checkers need.

### 6.2 Ordering guarantees

1. Total order `(time, tiebreak, seq)`. No two events compare equal.
2. Scheduling in the past is impossible (`at ≥ now`). Zero-delay scheduling is allowed and
   runs after every already-pending event at the same time with a lower key.
3. Within one step, effects are applied in the order the protocol emitted them.
4. Sends from one step get increasing `seq`s, so with equal latency and FIFO tiebreak they
   arrive in send order. On non-FIFO links they don't, by design.

### 6.3 Incarnations and staleness

This is where most hand-written simulators have subtle bugs.

- Each `NodeHost` has an `incarnation` counter that increments on every restart.
- **Timers** carry `(node, incarnation)`. A timer set by incarnation 3 that fires after the
  node restarted as incarnation 4 is discarded as `stale_timer`. Without this, a crashed
  leader's heartbeat timer would fire inside its own recovered process.
- **Messages already in flight from a crashed node are still delivered.** They're on the
  wire. The sender dying doesn't recall packets.
- **Messages to a node that is down at delivery time are dropped.** Messages addressed to a
  node that restarted before delivery go to the new incarnation, the same as a real host
  coming back on the same address.
- **Clients must cope with responses that arrive after they gave up.** This is essential for
  honest linearizability checking (§11.5).

### 6.4 Crash, restart and pause semantics

- **Crash:** `status = DOWN`. The protocol instance is discarded, so its volatile state
  literally ceases to exist. The disk is retained. Pending timers go stale.
- **Restart:** `incarnation += 1`. The node PRNG stream is re-derived as
  `node/<id>/<incarnation>`, `Protocol.boot(ctx, config, disk)` builds a fresh instance from
  durable state only, and its startup effects (such as arming the election timer) are
  applied.
- **Crash points (fault option):** "crash node X after the k-th effect of its next step."
  Without this, crashes only happen between steps, every step is atomic, and the ordering
  of `Persist` and `Send` *inside* a step is untestable. With it, a bug like "reply to the
  vote before persisting `votedFor`" becomes detectable: the reply is already in flight when
  the crash erases the vote, and the restarted node can vote again in the same term,
  breaking Election Safety.
- **Pause (phase 9):** models a GC stop-the-world or `SIGSTOP`. The node keeps its state.
  Deliveries queue and timers are deferred. When it resumes it acts on stale beliefs. A
  paused leader that wakes up still "being leader" is a classic scenario.

### 6.5 External inputs and the command journal

In a live session, user commands arrive at arbitrary wall-clock moments. If they were applied
"whenever the HTTP handler runs," the run would be impossible to reproduce.

```
HTTP handler ──▶ CommandInbox.put(cmd, future)
                    │   drained ONLY between slices, never during a step
                    ▼
Session:  vt = max(engine.now, cmd.requested_vt)
          entry = JournalEntry(ordinal, after_step=engine.step_index, vt=vt, cmd=cmd)
          journal.append(entry); persistence.enqueue(entry)
          engine.advance_clock(vt) if needed; engine.schedule(vt, kind_of(cmd), ...)
          future.set_result(Applied(step=engine.step_index, vt=vt))
```

**Replay:** the headless runner steps until `step_index == entry.after_step`, calls
`advance_clock(entry.vt)`, and schedules the same command. Scheduling happens at the same
point in the global `seq` sequence, so every later `seq` matches and the trace is identical.
Several commands drained in the same slice keep their `ordinal` order.

Pure presentation commands (pause, resume, speed, subscribe) don't affect simulation
semantics. They're logged for audit but not needed for replay.

### 6.6 Execution modes

| Mode | Driver | Use |
|---|---|---|
| `headless` | Plain loop, no asyncio | Unit and simulation tests, CLI, sweeps |
| `live` | `LiveSession` + `Pacer` on the asyncio loop | Interactive UI |
| `replay` | Headless + journal | Reproducing a live run or a failing seed |
| `scrub` (phase 9) | Restore nearest checkpoint ≤ target, run forward | Time travel in the UI |

### 6.7 The pacer (live mode)

```
anchor = (wall0, vt0); speed s (virtual µs per wall µs) or MAX
every tick (~33 ms wall):
    drain inbox → apply commands (§6.5)
    target = vt0 + s·(wall_now − wall0)                       # MAX: target = +∞
    outcome = engine.run_until(target, budget = 8 ms CPU or N steps)
    if budget ran out before target: lagging = True; re-anchor (never burst to catch up)
    hand StepRecords to the projection → broadcaster (one frame) and the persistence queue
    await asyncio.sleep(remaining tick time)
```

- `run_until` is inclusive and ends with `now = target` even if no event fell in the window.
  So "crash n3" clicked at display time 4.200 s happens at 4.200 s, not at the time of the
  last processed event (say 4.150 s).
- **Pause** stops ticking. **Resume** re-anchors. **Step(n)** is only allowed while paused:
  it runs exactly n steps and returns their records in the HTTP response.
- **Run-until-predicate** ("run until a leader is elected") is a headless-style burst, still
  time-sliced.
- The 8 ms CPU budget per tick keeps the asyncio loop responsive. At MAX speed the session
  uses about 25% of a core per 33 ms tick and the API stays responsive. A dedicated sweep
  uses the process pool instead.

### 6.8 Concurrency hazards in the platform itself

These are races in *our* code, not in the simulated system.

| Hazard | Consequence | Mitigation |
|---|---|---|
| HTTP handler mutates the World while the pacer is mid-slice | Torn state, non-reproducible order | All mutations go through the `CommandInbox`, drained only at slice boundaries |
| A WebSocket subscriber joins while frames are being produced | Missing or duplicated deltas between snapshot and stream | Snapshot capture and subscriber registration happen in one synchronous block (no `await` between), at a slice boundary. The snapshot is stamped with `step = N`, the first frame starts at `N+1`. |
| A slow browser | Unbounded memory, or the simulation blocks on `send()` | Per-subscriber bounded queue. On overflow, discard its queue and send `resync_required`. The simulation never awaits a client. |
| Two tabs sending conflicting controls | Ambiguous state | Commands are serialized through the inbox. Speed is last-writer-wins. Every command's response carries the step at which it took effect. |
| Client retries a POST | A fault applied twice | `Idempotency-Key` header, deduplicated per session |
| `step` while running | Undefined interleaving | Rejected with 409 unless paused |
| Session deleted mid-slice | Use-after-free style errors | Lifecycle state machine (`CREATED → RUNNING ⇄ PAUSED → STOPPING → STOPPED`). Deletion is a command processed at a boundary. |
| CPU-bound slice starves the loop | API timeouts, dropped WebSocket pings | CPU budget per slice. Sweeps in the process pool. Loop-lag metric exposed. |
| Concurrent SQLite writes | `database is locked` | One writer thread. Readers use separate WAL-mode connections. |
| Shutdown during active sessions | Lost journal tail | Graceful shutdown: stop pacers, flush writer queue, then close |

---

## 7. Node, network and Raft data models

### 7.1 Identifiers

- `NodeId = str` (`"n1"` … `"nN"`). A canonical sort order is defined, and every iteration
  over node collections uses it.
- `MessageId = int`, `StepIndex = int`, `Term = int`, `LogIndex = int` (1-based, 0 = empty).
- `TimerKey = (NodeId, incarnation, name)`.

### 7.2 Node host (generic, protocol-agnostic)

```python
class NodeStatus(Enum): UP, DOWN, PAUSED

@dataclass(slots=True)
class NodeHost:
    node_id: NodeId
    status: NodeStatus
    incarnation: int
    disk: SimulatedDisk                 # survives crashes
    clock: LocalClock                   # drift_ppm, offset_us
    protocol: Protocol | None           # None while DOWN: volatile state does not exist
    timers: dict[str, TimerHandle]      # name -> handle with current deadline
    pending_inbox: list[Envelope]       # only used while PAUSED (later: processing-time model)
    stats: NodeStats                    # observer-only counters, invisible to the protocol
```

### 7.3 What a protocol can see

```python
class NodeContext(Protocol):           # read-only
    node_id: NodeId
    peers: tuple[NodeId, ...]           # static membership (dynamic membership is phase 9)
    def local_time(self) -> int: ...    # drifted local clock, NOT global virtual time
    rng: Rng                            # this node's private stream for this incarnation

class Protocol(ABC):
    @classmethod
    def boot(cls, ctx: NodeContext, config: Any, disk: DiskView) -> tuple["Protocol", list[Effect]]: ...
    def on_message(self, src: NodeId, msg: Message, ctx: NodeContext) -> list[Effect]: ...
    def on_timer(self, name: str, ctx: NodeContext) -> list[Effect]: ...
    def on_client_request(self, req: ClientRequest, ctx: NodeContext) -> list[Effect]: ...
    def view(self) -> NodeView: ...     # immutable projection for observers and the UI
```

### 7.4 Effects

```python
Send(dst: NodeId, msg: Message)
SetTimer(name: str, after_local_us: int)      # replaces any timer with the same name
CancelTimer(name: str)
PersistHardState(term: int, voted_for: NodeId | None)
PersistLogAppend(entries: tuple[LogEntry, ...])
PersistLogTruncate(from_index: int)
Apply(index: int, command: Command)           # to the replicated state machine
Respond(client_id, request_id, result: Ok | Redirect(leader_hint) | NotLeader | Error)
Annotate(kind: str, fields: Mapping)          # became_candidate, became_leader, stepped_down,
                                              # commit_advanced, vote_granted, ...
```

- Log persistence is op-based (append/truncate) rather than "rewrite the whole log," which
  would be O(n) per write and would hide where truncations happen.
- `Annotate` is how the UI learns semantic events from the node's own point of view, with no
  god's-eye inference.
- **Persistence is synchronous and durable when applied** by default. A later fsync-latency
  and lost-unsynced-writes model is an assumption-violating fault mode (§1.1).

### 7.5 Simulated disk

- Holds a hard-state record and an append-only log segment. Ops apply atomically, one effect
  at a time.
- Exposes `DiskView`, a read-only view for `boot()`.
- Metrics: bytes written, op count. Later: fsync latency, lost-write fault.

### 7.6 Local clock

`LocalClock(drift_ppm, offset_us)`:

- A timer of local duration `d` fires after `d · (1 + drift_ppm·1e-6)` virtual µs, rounded
  deterministically to an integer.
- `local_time()` returns `offset + vt · (1 + drift)`.
- Drift is what makes lease-based reads breakable in phase 8.

### 7.7 Raft protocol state (extended paper, Figure 2)

```python
@dataclass(frozen=True, slots=True)
class LogEntry:
    term: int
    index: int
    command: Command          # ClientCommand(client_id, seq, op) | NoOp | (later) ConfigChange

@dataclass(slots=True)
class HardState:              # durable (on SimulatedDisk), plus the log
    current_term: int
    voted_for: NodeId | None

@dataclass(slots=True)
class RaftVolatile:           # lost on crash
    role: Role                # FOLLOWER | CANDIDATE | LEADER   (+ PRE_CANDIDATE with PreVote)
    leader_hint: NodeId | None
    commit_index: int         # volatile per the paper: re-learned from the leader after restart
    last_applied: int         # state machine rebuilt by re-applying from index 1 (until snapshots)
    votes_granted: frozenset[NodeId]
    election_deadline_local: int

@dataclass(slots=True)
class LeaderState:            # exists only while LEADER
    next_index: dict[NodeId, int]
    match_index: dict[NodeId, int]
```

**Messages:**

```python
RequestVote(term, candidate_id, last_log_index, last_log_term)          # + pre_vote flag later
RequestVoteResponse(term, vote_granted)
AppendEntries(term, leader_id, prev_log_index, prev_log_term,
              entries: tuple[LogEntry, ...], leader_commit)
AppendEntriesResponse(term, success, match_index, conflict_index, conflict_term)
```

`AppendEntriesResponse.match_index` is not in the paper's minimal RPC, and it is not
optional here. On a network that reorders and duplicates, the leader can't infer from its
*current* `next_index` which request a success response answers. Setting
`match_index = next_index − 1` on a stale success can advance `match_index` past what the
follower actually holds, and that can lead to committing an entry that isn't on a majority.
The follower computes `match_index = prev_log_index + len(entries)`, and the leader takes
`max(old, resp.match_index)`.

### 7.8 Raft correctness rules this design must get exactly right

These are the well-known places where implementations go wrong. Each is a scenario test,
and most are also a planted-bug flag (§11.4).

1. Any message with `term > current_term` makes the node adopt the term, clear `voted_for`,
   become follower, and **persist before acting further**.
2. Grant a vote only if `voted_for ∈ {None, candidate}` **and** the candidate's log is at
   least as up-to-date: compare last term first, then last index. Persist `voted_for` before
   the reply is sent (crash points make this testable).
3. Reset the election timer **only** when granting a vote, accepting `AppendEntries` from the
   current-term leader, or starting an election. Resetting on *any* message hurts liveness.
4. On a successful consistency check, for each incoming entry: if an existing entry has the
   same index and a different term, truncate from there and append. If the term is the same,
   **skip it and do not truncate.** Truncating on a stale or reordered `AppendEntries` can
   erase entries the follower already acknowledged, which may be committed.
5. Follower `commit_index = min(leader_commit, index of last new entry)`, not the last log
   index. An unverified stale suffix may follow.
6. A leader commits index N only if `log[N].term == current_term` and a majority has
   `match_index ≥ N` (Figure 8). Prior-term entries are committed only indirectly.
7. A new leader appends a no-op in its term, so prior-term entries commit promptly. This is
   also needed for ReadIndex.
8. Ignore responses from older terms. Never decrement `next_index` from a stale failure
   response. Keep `next_index ≥ 1` and `match_index` monotonic.
9. Count only vote responses for the candidate's *current* term.
10. Apply strictly in index order, exactly once per incarnation. The client dedup table is
    part of the replicated state machine, so retries are deduplicated identically on every
    replica and after every restart.

### 7.9 Network data model

```python
@dataclass(frozen=True, slots=True)
class Envelope:
    msg_id: MessageId
    src: NodeId
    dst: NodeId
    src_incarnation: int
    sent_at: VTime
    deliver_at: VTime
    payload: Message
    size_bytes: int           # modeled, for bandwidth later and for UI
    duplicate_of: MessageId | None
    lamport: int              # sender's Lamport clock, for the space-time diagram

@dataclass(frozen=True, slots=True)
class LinkPolicy:
    latency: LatencyModel     # Constant | Uniform | LogNormal | Pareto, sampled then quantized to µs
    drop_prob: float = 0.0
    dup_prob: float = 0.0
    fifo: bool = False
    bandwidth_bps: int | None = None          # phase 9: serialization delay + queueing

@dataclass(frozen=True, slots=True)
class PartitionRule:
    rule_id: str
    blocked: frozenset[tuple[NodeId, NodeId]] # DIRECTED (src, dst) pairs

class Topology:
    nodes: tuple[NodeId, ...]
    default: LinkPolicy
    overrides: dict[tuple[NodeId, NodeId], LinkPolicy]
    rules: dict[str, PartitionRule]           # a link is up iff no active rule blocks it
```

**Why rules and not a connectivity matrix.** Faults overlap. "Heal partition P1" must not
accidentally heal "isolate n4" (P2). Rules compose and heal independently. The matrix is a
derived cache. A symmetric partition `{n1,n2} | {n3,n4,n5}` expands to blocked pairs in both
directions. An asymmetric one blocks a single direction. Asymmetric partitions are what make
PreVote and CheckQuorum necessary.

**`Network.submit(env)` pipeline:**

```
draw fixed tuple (r_drop, r_lat, r_dup, r_dup_lat) from the network stream
if check_at_send and not link_up(src, dst):  record DROP(partition_at_send); return
if r_drop < drop_prob:                       record DROP(loss);              return
deliver_at = now + latency.sample(r_lat)
if fifo: deliver_at = max(deliver_at, last_delivery[src, dst] + 1); update last_delivery
schedule DELIVER(env) at deliver_at;         record SEND
if r_dup < dup_prob: schedule a duplicate with latency.sample(r_dup_lat); record DUP
```

At delivery the World checks `link_up` again (if `check_at_delivery`, the default), so a
partition cuts messages already in flight. Both checks are configurable because they model
different realities.

---

## 8. API and WebSocket architecture

### 8.1 Resource model

- **Experiment:** an immutable, versioned `ExperimentSpec` plus metadata.
- **Run:** one execution of an experiment with a seed. Either live (interactive, journaled)
  or headless.
- **Sweep:** many headless runs over a seed range, with aggregated results.

### 8.2 Example experiment spec

```yaml
spec_version: 1
name: leader-crash-under-asymmetric-partition
protocol: raft
cluster: { size: 5 }
raft:
  election_timeout_ms: [150, 300]
  heartbeat_ms: 50
  features: { prevote: false, check_quorum: false, fast_backtrack: true }
network:
  default_link: { latency: { dist: lognormal, median_ms: 5, sigma: 0.6 }, drop: 0.01, dup: 0.001, fifo: false }
  check_at_send: true
  check_at_delivery: true
clocks: { max_drift_ppm: 100 }
workload:
  clients: 3
  rate_per_s: 20
  ops: { put: 0.3, get: 0.3, append: 0.4 }     # non-idempotent ops make duplicates observable
  keys: 8
  client_timeout_ms: 500
faults:
  - { at: 2s, action: crash, target: current_leader }
  - { at: 3s, action: partition, id: p1, directed: [[n1, n2]] }    # n1 can't reach n2, n2 can reach n1
  - { at: 6s, action: heal, id: p1 }
  - { at: 7s, action: restart, target: all_down }
nemesis: { enabled: false }
duration: 30s
checks: [election_safety, leader_append_only, log_matching, leader_completeness,
         state_machine_safety, commit_soundness]
stop_on_violation: true
```

### 8.3 REST endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/experiments` | Create from spec (validated, normalized, hashed) |
| `GET` | `/api/experiments` · `/api/experiments/{id}` | List and detail |
| `POST` | `/api/experiments/{id}/runs` | Start a run `{seed, mode: live\|headless}` |
| `GET` | `/api/runs/{id}` | Status, `vt`, `step`, speed, lagging flag, summary metrics |
| `POST` | `/api/runs/{id}/control` | `{action: pause\|resume\|step\|set_speed\|run_until, ...}` |
| `POST` | `/api/runs/{id}/faults` | `{action: crash\|restart\|pause\|partition\|heal\|set_link\|set_drift, ...}` |
| `POST` | `/api/runs/{id}/client-ops` | Inject a client operation |
| `GET` | `/api/runs/{id}/state?step=N` | Projection snapshot (current, or via checkpoint replay in phase 9) |
| `GET` | `/api/runs/{id}/events?from_step&limit&kinds&node` | Paginated trace |
| `GET` | `/api/runs/{id}/nodes/{nid}/log?from&to` | Log window |
| `GET` | `/api/runs/{id}/violations` | Invariant violations with step, `vt` and evidence |
| `GET` | `/api/runs/{id}/journal` | The input journal (for export and replay) |
| `POST` | `/api/runs/{id}/replay` | Headless replay, returns divergence report |
| `POST` | `/api/sweeps` · `GET /api/sweeps/{id}` | Seed sweeps and their failing seeds |

Every mutating run command returns `{applied_at_step, vt}` once it has actually been applied
at a slice boundary. The handler awaits the command's future. Mutating requests accept an
`Idempotency-Key`.

### 8.4 WebSocket protocol: `/ws/runs/{run_id}`

**Direction:** server to client for data. Client to server only for subscription management
(`subscribe`, `resync`, `set_detail`). Commands stay on REST, so there's exactly one command
path, it is auditable, and it has request/response semantics.

**Message types** (a discriminated union on `type`; every message carries `v` (protocol
version) and `run_id`):

| Type | Payload |
|---|---|
| `hello` | protocol version, server capabilities |
| `snapshot` | `step`, `vt`, full projection (nodes, links, partitions, in-flight messages, log tails, status) |
| `frame` | `from_step`, `to_step`, `vt`, `patches[]` (projection diffs), `events[]` (trace records filtered by detail level), `status` |
| `status` | running/paused/lagging, speed, loop lag |
| `violation` | invariant, step, `vt`, evidence |
| `resync_required` | reason (`queue_overflow`, `gap`, `version_mismatch`) |
| `error` | code, message |

**Handshake and consistency:**

1. The client sends `subscribe {detail: full|summary, resume_from_step?}`.
2. At the next slice boundary, synchronously, the server captures a snapshot at step N and
   registers the subscriber.
3. The server sends `snapshot(step=N)`, then `frame(from_step=N+1, …)`, and so on.
4. The client checks `frame.from_step == last_to_step + 1`. On a gap it sends `resync`.

**Frames, not per-event messages:** one frame per pacer tick (about 30 Hz). At 1× a 5-node
cluster produces about 200 steps per virtual second, so streaming every event is fine. At
100× that's about 20,000 per second, and the frame switches to `summary` detail: exact node
patches, but message events aggregated into per-link counts. The UI shows "animation
suppressed at this speed" instead of pretending.

**Backpressure:** each frame is serialized once to bytes, and the same bytes are enqueued to
every subscriber. Each subscriber has a bounded queue of 64 frames and a writer task. On
overflow its queue is discarded and `resync_required` is sent. The simulation never awaits a
socket.

**The server owns projections.** `patches` are diffs of the node view model computed in
Python. The TypeScript client applies them and never re-derives protocol state from raw
events. Two reducers in two languages would inevitably drift apart. Raw events feed only the
timeline, the space-time diagram and the message animation.

### 8.5 Schema contract

Pydantic models for REST DTOs and WebSocket messages are the single source of truth. A
dev-time script exports OpenAPI and JSON Schema and generates TypeScript types into
`frontend/src/api/generated/`. A check regenerates them and fails on any diff.

### 8.6 Frontend data flow

- **Store slices:** `session` (status, `vt`, speed), `nodes` (by id), `links`, `partitions`,
  `inflight` (keyed by `msg_id`, removed on deliver or drop), `timeline` (ring buffer, capped
  at 10k), `logs` (windowed per node), `violations`, `experiments`.
- **Ingestion:** the WebSocket handler accumulates incoming frames outside React and commits
  to Zustand once per `requestAnimationFrame`. Components subscribe with narrow selectors.
- **Display clock:** interpolates virtual time between frames using the current speed and
  re-syncs to the server `vt` on each frame. In-flight message dots are positioned at
  `(display_vt − sent_at) / (deliver_at − sent_at)` along their edge, on a canvas overlay.
- **Space-time diagram:** one horizontal line per node, messages drawn as arrows from
  `(src, sent_at)` to `(dst, deliver_at)`, drops marked where the message died, crashes as
  gaps. This is the most honest view of a distributed execution and makes reordering and
  partitions visible at a glance.
- **Log inspector:** per-node logs side by side, aligned by index, colored by term, with
  commit and applied markers, and conflicting suffixes highlighted.

---

## 9. Persistence model

```sql
experiments(id TEXT PK, name, created_at, spec_json, spec_hash, spec_version)
runs(id TEXT PK, experiment_id FK, seed INTEGER, mode, status, created_at, ended_at,
     code_version, python_version, platform, final_step, final_vt, trace_hash,
     outcome_json)                                   -- outcome: pass | violation | error
journal_entries(run_id, ordinal, after_step, vt, command_json,
     PRIMARY KEY(run_id, ordinal))
checkpoints(run_id, step, vt, state_hash, snapshot_blob NULL,
     PRIMARY KEY(run_id, step))
violations(run_id, step, vt, invariant, evidence_json)
metrics(run_id, name, value, PRIMARY KEY(run_id, name))
sweeps(id, experiment_id, seed_from, seed_to, status, summary_json, created_at)
sweep_results(sweep_id, seed, outcome, run_id NULL, PRIMARY KEY(sweep_id, seed))
trace_events(run_id, step, vt, kind, node_id, data_json,      -- OPTIONAL cache
     PRIMARY KEY(run_id, step))
```

- **The source of truth is `(spec, seed, journal, code_version)`.** Everything else can be
  rebuilt. `trace_events` is written only for live runs (for timeline paging) or on request,
  with a retention policy.
- **Divergence detection.** Replay compares state hashes at each checkpoint. A mismatch
  reports the first divergent checkpoint window, then bisects by replaying that window with
  per-step hashes. A code change that alters behaviour therefore fails loudly instead of
  quietly producing a different story for an old experiment.
- **Writes:** one writer thread, `executemany` in transactions of up to about 5,000 rows or
  100 ms, WAL mode, `synchronous=NORMAL`. Simulation threads never block on SQLite.
- Wall-clock timestamps (`created_at`) live only here, outside the core.

---

## 10. Phased implementation roadmap

Each phase ends in a working, tested increment and has explicit exit criteria. A phase isn't
done until its criteria pass.

### Phase 0: Foundations (small)
- `pyproject.toml`, `uv` environment, ruff, mypy `--strict`, pytest, Hypothesis,
  import-linter, pre-commit, Makefile.
- Architecture test: an AST scan for banned imports and `hash()` calls in core layers.
- ADR template, plus ADRs for the decisions in §13.
- **Exit:** `make check` is green. A deliberately planted `import time` in `core` fails the
  architecture test.

### Phase 1: Deterministic DES kernel
- `VTime`, `EventQueue` (lazy cancel, compaction), PRNG with stream derivation, `Engine`
  (`step`, `run_until`, `advance_clock`, observers), trace records, canonical codec,
  rolling trace hash.
- **Exit:** ordering property tests pass. PRNG known-answer tests pass. Same-seed traces
  match across two processes with different `PYTHONHASHSEED`. Benchmark baseline recorded.

### Phase 2: Nodes, disk, network, fault primitives, toy protocols
- `NodeHost` (lifecycle, incarnations, timers with drift and lazy reset), `SimulatedDisk`,
  `Network` (latency models, drop, dup, FIFO, partition rules, send/delivery checks),
  crash, restart and partition actions, crash points. Toy protocols: ping-pong and flooding
  broadcast.
- Snapshot capture and restore.
- **Exit:** network property tests (§11.2) pass. Stale timers never fire. Snapshot → restore
  → continue gives the same hash as an uninterrupted run.

### Phase 3: Thin vertical slice (runtime + API + WebSocket + minimal UI)
- `LiveSession`, `Pacer`, `CommandInbox`, `Journal`, projections, broadcaster. FastAPI
  create/control/fault endpoints. WebSocket snapshot + frames. React: React Flow topology,
  node status, canvas message dots for the toy protocol, play/pause/step/speed, crash and
  partition buttons.
- Why this early: the runtime boundary (pacing, snapshot consistency, backpressure,
  journaling) is the most likely place for an architectural mistake. It's cheaper to find
  that with a toy protocol than after Raft exists.
- **Exit:** AC-RT-1..5 pass for the toy protocol. A live session with interactive faults
  replays headless to the identical trace hash.

### Phase 4: Raft leader election
- Terms, `RequestVote`, randomized timeouts, heartbeats (empty `AppendEntries`), step-down.
  Election Safety observer. Metrics: time to leader, election count, split votes.
- Scripted scenarios: a split vote resolves; a minority partition can't elect a leader; a
  stale leader steps down on seeing a higher term.
- **Exit:** AC-RAFT-1 and AC-LIVE-1 pass.

### Phase 5: Log replication, commitment, state machine
- `AppendEntries` with entries, consistency check, conflict resolution, optional fast
  backtracking, current-term commit rule, leader no-op, apply, KV with dedup, client
  redirect and retry.
- Observers: Log Matching, Leader Append-Only, Leader Completeness, State Machine Safety,
  commit soundness. Planted-bug flags (§11.4).
- Scripted scenarios: paper Figure 7 (divergent follower logs converge) and Figure 8 (the
  prior-term commit hazard).
- **Exit:** AC-RAFT-2..4 and AC-LIVE-2 pass.

### Phase 6: Experiments, faults, persistence, replay, sweeps
- `ExperimentSpec`, fault schedules with predicate targets, nemesis with safety caps (such
  as "at most f nodes down" for liveness experiments, uncapped for safety experiments),
  `HeadlessRunner`, `SweepExecutor`, SQLite schema and migrations, writer thread,
  checkpoints, replay with divergence detection, failing-seed reports.
- CLI: `dslab run | sweep | replay`.
- **Exit:** AC-EXP-1..4 pass.

### Phase 7: Full visualization
- Space-time diagram, log inspector, virtualized timeline (filter, then click to jump),
  leaders-by-term panel, invariant violations panel with evidence, metrics charts, experiment
  history and run comparison, message inspector.
- **Exit:** AC-UI-1..4 pass.

**MVP = Phases 0–7.**

### Phase 8: Client consistency and linearizability (strongly recommended)
- Client sessions, a history recorder with `invoke / ok / fail / info` (info = outcome
  unknown), a Wing–Gong linearizability checker with per-key P-compositionality, and read
  paths: through the log, ReadIndex, lease reads, and follower reads (deliberately stale).
- Clock-drift fault.
- **Exit:** AC-LIN-1..3 pass.

### Phase 9: Advanced
- PreVote, CheckQuorum, leadership transfer, log compaction + `InstallSnapshot`,
  single-server membership changes, process pause fault, processing-time/inbox model,
  bandwidth model, time-travel scrubbing, automatic shrinking of failing fault schedules,
  more protocols (Multi-Paxos, chain replication, CRDT gossip).

---

## 11. Testing strategy and acceptance criteria

### 11.1 Test layers

| Layer | Tooling | Scope | Cadence |
|---|---|---|---|
| Static | ruff, mypy `--strict`, import-linter, AST banned-API test | All of `src/` | Every commit |
| Unit | pytest | Each module in isolation (`RaftNode` driven by hand-crafted inputs, asserting returned effects) | Every commit |
| Property | Hypothesis | Queue ordering, network invariants, `RaftLog` against a reference list model, codec round-trips, PRNG stream independence | Every commit |
| Scenario | pytest + scripted fault schedules | Paper figures and known edge cases, with exact assertions | Every commit |
| Simulation | Seed sweeps + nemesis + all observers | Randomized search for safety violations | 200 seeds per commit, 10,000 nightly |
| Planted bugs | Bug flags + sweeps | Proves the checkers detect real bugs | Nightly |
| Determinism | Subprocess runs with different `PYTHONHASHSEED`, snapshot round-trip, observers on/off | Reproducibility contract | Every commit |
| API / WS | httpx `AsyncClient`, Starlette `TestClient` | Endpoints, handshake, gaps, resync, slow consumer, idempotency | Every commit |
| Contract | Type generation diff | Python ↔ TypeScript schema sync | Every commit |
| Frontend | Vitest (store, patch application, display clock), Playwright smoke test (local) | UI logic | Every commit / pre-release |
| Performance | pytest-benchmark | Kernel and Raft throughput, regression gate at −20% | Nightly |

### 11.2 Network property tests (examples)
- With an active partition rule, zero deliveries across blocked directed pairs, including
  messages that were in flight when the rule was added (when `check_at_delivery` is on).
- FIFO links: per-link delivery order equals send order over 10,000 random sends.
- Observed drop rate falls within the 99.9% binomial interval of `drop_prob`. Because seeds
  are fixed this can't flake. It either passes for that seed set or it doesn't.
- Healing rule P1 never affects pairs blocked by rule P2.

### 11.3 Raft invariant observers (independent of node code)

The checkers recompute everything from trace records (disk ops and annotations). They never
call `RaftLog` or reuse protocol code. A checker that shares code with the implementation
shares its bugs.

| Invariant | Incremental check | Cost |
|---|---|---|
| Election Safety | `term → leader` map, updated on `became_leader` | O(1) per event |
| Leader Append-Only | Flag any `PersistLogTruncate` on a node whose role is leader in the current term | O(1) |
| Log Matching | The observer keeps a **prefix hash chain** per node (`h_i = H(h_{i−1}, term_i, cmd_i)`) and a global map `(index, term) → h`. Any mismatch is a violation. | O(k) per k changed entries |
| Leader Completeness | On `became_leader` in term T: for the highest committed index c, the new leader's chain hash at c must equal the recorded committed hash | O(1) per election |
| State Machine Safety | Global map `index → (term, cmd hash)` checked on every `Apply` | O(1) |
| Commit soundness | When a node announces `commit_index = N`, a majority of disks must hold an entry whose chain hash matches at N | O(n) per commit |

**A subtle limit, stated honestly.** The classic Figure 8 bug (a leader committing a
prior-term entry by counting replicas) **passes** commit soundness at the moment of commit,
because the entry really is on a majority. The violation only appears later, when a
different leader overwrites it, and it's then caught by Leader Completeness or State Machine
Safety. That needs a specific schedule, which is why both the scripted Figure 8 scenario
*and* randomized search are required.

### 11.4 Planted bugs (mutation testing of the checkers)

Feature flags in `raft/config.py`, available only in test builds:

| Flag | Bug | Expected detector |
|---|---|---|
| `bug_commit_prior_term` | Count replicas for prior-term entries | Figure 8 scenario; Leader Completeness / SM Safety in sweeps |
| `bug_vote_ignores_log` | Skip the up-to-date check | Leader Completeness |
| `bug_truncate_on_match` | Truncate even when the terms match | Log Matching / SM Safety (needs reordering) |
| `bug_reply_before_persist` | Send the vote before persisting `voted_for` | Election Safety (needs crash points) |
| `bug_forget_vote_on_restart` | Don't persist `voted_for` | Election Safety |
| `bug_match_from_next_index` | Derive `match_index` from `next_index` | Commit soundness / SM Safety (needs reordering or dup) |
| `bug_follower_commit_last_index` | Follower commits up to last log index | SM Safety |
| `bug_reset_timer_any_msg` | Reset the election timer on any message | Liveness metric regression (not safety) |

### 11.5 Linearizability (phase 8)
- History events: `invoke`, `ok`, `fail` (definitely not applied), `info` (unknown, e.g. a
  timeout). An `info` operation may take effect at any point after its invocation, up to the
  end of the history. Treating timeouts as failures is the classic way to get false "pass"
  results.
- The workload uses non-idempotent operations (`append`, `cas`), because duplicated
  application of a plain `put` is invisible.
- The checking cost is exponential in concurrency in the worst case. Histories are bounded
  (few concurrent clients, per-key decomposition), and a checker timeout reports **unknown**,
  never pass.

### 11.6 Acceptance criteria

All numbers are virtual time unless marked wall. Performance targets are provisional until
the Phase 1 baseline exists, after which they become regression gates.

| ID | Criterion |
|---|---|
| **AC-DET-1** | For 100 different specs, the same `(spec, seed)` yields identical trace hashes across 2 processes run with different `PYTHONHASHSEED`. |
| **AC-DET-2** | Snapshot at step N → restore → run M steps gives the same hash as an uninterrupted N+M run, for N, M ∈ {0, 1, 1000, 50000}. |
| **AC-DET-3** | A live session with ≥ 20 interactive commands, replayed headless from its journal, matches every checkpoint hash. |
| **AC-DET-4** | Trace hash is identical with all observers and the UI projection attached and with none. |
| **AC-KER-1** | Kernel ≥ 250k no-op events/s (wall). 5-node Raft ≥ 20k steps/s with observers off and ≥ 8k with all invariants on, on a recent laptop core. |
| **AC-NET-1** | All §11.2 properties hold. |
| **AC-RAFT-1** | 0 Election Safety violations across 10,000 seeds × 60 s with a nemesis (crash/restart, symmetric and asymmetric partitions, 20% loss, 5% duplication, heavy reordering, crash points). |
| **AC-RAFT-2** | 0 violations of any §11.3 invariant under the same sweep with client load. |
| **AC-RAFT-3** | Every safety-relevant planted bug (§11.4) is detected within ≤ 2,000 seeds. The Figure 8 bug is detected deterministically by its scripted scenario. |
| **AC-RAFT-4** | Scripted Figure 7 and Figure 8 scenarios produce the outcomes described in the paper. |
| **AC-LIVE-1** | Stable network, timeouts 150–300 ms, 5 ms median latency: p99 time-to-leader after a leader crash < 1 s across 1,000 seeds. |
| **AC-LIVE-2** | With a connected majority and no faults for 5 s, every client operation issued in that window completes. |
| **AC-RT-1** | API p99 latency < 50 ms (wall) while a live session runs at MAX speed. |
| **AC-RT-2** | A WebSocket client that stops reading does not change simulation throughput by > 5% and receives `resync_required` after its queue limit. |
| **AC-RT-3** | Page reload mid-run resynchronizes within one frame, with no gaps or duplicate steps (verified by step continuity). |
| **AC-RT-4** | Every fault command's response reports the exact `applied_at_step`, and the journal agrees. |
| **AC-RT-5** | At 1×, end-to-end latency from step executed to frame received < 100 ms (wall) on localhost. |
| **AC-EXP-1** | Spec JSON/YAML round-trips and normalized-spec hashes are stable. |
| **AC-EXP-2** | A 1,000-seed sweep runs on N worker processes, persists results, and lists failing seeds with one-command replay. |
| **AC-EXP-3** | A replayed failing run reproduces the same violation at the same step. |
| **AC-EXP-4** | Changing a protocol constant makes replay of an old run report divergence at the first affected checkpoint. |
| **AC-UI-1** | 5 nodes at 1× renders at ≥ 50 fps. 9 nodes at 10× renders at ≥ 30 fps (summary mode allowed). |
| **AC-UI-2** | Timeline with 10k events scrolls without dropped frames (virtualized). |
| **AC-UI-3** | Every fact shown in the UI is traceable to a projection field or trace record. No client-side protocol inference. |
| **AC-UI-4** | Two nodes believing they're leader in different terms are shown as such, and are *not* flagged as a violation. |
| **AC-LIN-1** | 1,000 chaos seeds with log reads and ReadIndex produce linearizable histories, or `unknown` at a stated rate below 1%. |
| **AC-LIN-2** | Lease reads with clock drift beyond the lease bound produce a detected linearizability violation. |
| **AC-LIN-3** | Follower reads produce detected stale reads. The checker passes and fails a hand-built suite of known histories. |

**Throughput sanity check behind these numbers:** one heartbeat round in a 5-node cluster is
about 9 steps (1 timer, 4 deliveries, 4 responses). At a 50 ms heartbeat that's about 180
steps per virtual second, plus client load. Call it about 20k steps per 60-second run. A
10,000-seed nightly sweep is about 200M steps. With all checkers on (8–20k steps/s per core)
that's roughly 3–7 core-hours, or 25–50 minutes on 8 cores. That's why the per-commit sweep
is 200 seeds and the full sweep runs nightly.

---

## 12. Risk register

### 12.1 Determinism risks

| ID | Risk | Mitigation | Early warning |
|---|---|---|---|
| R-D1 | Iterating a `set` of string `NodeId`s. Order depends on per-process hash randomization. | Use sorted tuples or `dict`s. Cross-process `PYTHONHASHSEED` test. | AC-DET-1 fails |
| R-D2 | Wall clock, `uuid4`, global `random` or `hash()` leaking into the core | AST banned-API test, import-linter | Static check fails |
| R-D3 | Float time or float-derived ordering | Integer µs. Latency samples quantized immediately. Floats only in configuration (probabilities), encoded exactly with `float.hex()`. | mypy --strict (time is typed `int`) |
| R-D4 | Same-time ties ordered by accident (object identity, dict churn) | Unique `seq` in every heap key. Explicit tiebreak policy. | Property test |
| R-D5 | External commands applied at a non-reproducible point | Inbox drained only at slice boundaries. Journal records `after_step`. | AC-DET-3 fails |
| R-D6 | Observers perturbing the run (consuming RNG, scheduling) | Observer interface has no access to RNG or engine. On/off hash test. | AC-DET-4 fails |
| R-D7 | Snapshot misses some state (RNG, timer deadlines, heap, FIFO bookkeeping) | Round-trip test at many N. Snapshot code is generated from dataclass fields where possible. | AC-DET-2 fails |
| R-D8 | Python version or platform differences (PRNG algorithms, libm last-bit differences in `log`/`exp`) | Own PRNG. Quantize samples. Record Python and platform per run. Guarantee: same code + Python minor version + platform. | Replay divergence on another machine |
| R-D9 | Code changes silently altering old experiments | `code_version` per run, checkpoint hashes, divergence report | AC-EXP-4 |

### 12.2 Race conditions in the platform
Covered in §6.8. The structural answer is: **one owner per World, one entry point for
mutations (the inbox), one writer for SQLite, and nobody ever awaits a client.**

### 12.3 Consistency risks: is the simulated system *really* correct?

| ID | Risk | Mitigation |
|---|---|---|
| R-C1 | Subtle Raft bugs (§7.8) | Follow Figure 2 literally, scenario tests for each rule, randomized sweeps with crash points, duplication and reordering |
| R-C2 | **Checkers with blind spots give false confidence.** This is the biggest credibility risk. | Independent re-implementation inside observers (prefix hash chains, no shared code), planted bugs with required detection rates, scripted scenarios for bugs randomized search finds rarely |
| R-C3 | The fault model is too gentle (crashes only between steps, perfect disks) | Crash points, asymmetric partitions, duplication, pause faults. Assumption-violating modes added later and labelled. |
| R-C4 | Linearizability "passes" because indeterminate ops are treated as failures, or because ops are idempotent | `info` semantics, non-idempotent ops, `unknown` result on checker timeout |
| R-C5 | The UI implies global truths that don't exist ("the leader", "the committed log") | Per-node beliefs in the UI. Observer-derived facts labelled as observer facts. AC-UI-4. |
| R-C6 | Liveness confused with safety (sweeps "pass" because nothing happened) | Liveness metrics per run (commits/s, time-to-leader, availability). Sweeps fail if progress falls below a floor while a majority is healthy. |

### 12.4 Scalability bottlenecks

| ID | Bottleneck | Analysis | Mitigation |
|---|---|---|---|
| R-SC1 | Python step cost | Roughly 20–50 µs per Raft step, so about 20–50k steps/s per core. Fine for 3–9 nodes interactively and for sweeps via process parallelism. 100+ node gossip at MAX speed will be slow. | Lean hot path (slotted dataclasses, no Pydantic, no logging per step unless enabled), lazy timer reset, profile per phase. Keep mypyc/Cython as an option, not a plan. |
| R-SC2 | Trace volume | About 150 B per record. A 1-hour virtual run is about 650k records (about 100 MB). Storing traces for a 10k-seed sweep is about 200M rows: infeasible. | Journal + checkpoints as source of truth, traces only on demand, retention policy |
| R-SC3 | CPU-bound sessions on the asyncio loop | Each MAX-speed session uses up to 8 ms of every 33 ms tick. More than about 3 concurrent MAX sessions degrade the API. | Session CPU budget, admission limit, `SessionBackend` interface allowing process-per-session later |
| R-SC4 | Invariant checking cost | Naive Log Matching is O(n²·L) per step | Incremental hash-chain checks (§11.3) |
| R-SC5 | WebSocket serialization per client | JSON encoding per subscriber multiplies cost | Serialize each frame once. Summary detail at high speed. msgpack later if needed. |
| R-SC6 | Browser rendering | Thousands of SVG/React elements per second | Canvas overlay for messages, rAF-batched store commits, bounded buffers, virtualized lists |
| R-SC7 | Heap growth from cancelled timers | One dead entry per heartbeat per follower | Lazy timer reset + compaction |
| R-SC8 | Snapshot cost via `deepcopy` | Large logs make checkpoints slow | Checkpoint hash every N steps, full snapshot every M·N. Later: structural sharing for logs. |

### 12.5 Project risks

| ID | Risk | Mitigation |
|---|---|---|
| R-P1 | Scope creep (Paxos, snapshots, membership before Raft is solid) | Phase gates with acceptance criteria. MVP = phases 0–7. |
| R-P2 | Visual polish crowding out correctness | Correctness (phases 1–6) runs headless first. The UI consumes a proven core. |
| R-P3 | Fidelity gaps (zero-time handlers, no bandwidth, no CPU contention), so some real phenomena can't happen (e.g. election storms from leader overload) | State the gaps in `docs/fault-model.md`. Processing-time and bandwidth models in phase 9. |
| R-P4 | Python ↔ TypeScript schema drift | Generated types with a CI diff check |

---

## 13. Decisions requiring your approval

| # | Decision | Alternative considered | Recommendation |
|---|---|---|---|
| D1 | Synchronous sans-IO core, asyncio only at the edges | Coroutine protocols on a virtual-time asyncio loop | **Sans-IO.** Coroutines read more naturally but make crash semantics, snapshots and determinism much harder. |
| D2 | Own PRNG (PCG32 / xoshiro256**) | `random.Random` | **Own PRNG**, for cross-version stability and trivial snapshots |
| D3 | Journal + checkpoints as source of truth, traces optional | Persist every event | **Journal**, for storage cost and to make replay a first-class feature |
| D4 | LiveSessions in-process, time-sliced, behind a `SessionBackend` interface | Process per session from day one | **In-process first**, with process-per-session kept as a later option |
| D5 | Server-owned projections streamed as patches | Client-side reducers over raw events | **Server-owned**, so there's one source of truth for view state |
| D6 | Thin vertical slice (phase 3) before Raft | UI last | **Slice early**, to de-risk the runtime boundary |
| D7 | MVP = phases 0–7, linearizability as phase 8 | Include linearizability in MVP | **Your call.** Phase 8 is what turns "consistency guarantees" from a claim into a checked fact. |
| D8 | Time unit = integer µs | ns | **µs** |
| D9 | Python package `dslab`, `uv` for environments, argparse CLI | Poetry, Typer | **As proposed.** Minimal dependencies. |

Once approved, implementation starts at Phase 0 → Phase 1. Each phase is delivered with its
tests and the relevant acceptance criteria demonstrated.
