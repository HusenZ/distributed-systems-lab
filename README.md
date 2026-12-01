# Distributed Systems Laboratory (`dslab`)

A local-first, deterministic simulation platform for distributed protocols. Independent
simulated nodes talk over a simulated network that loses, duplicates, delays and reorders
messages, while you crash nodes, cut the network and watch what a protocol (currently Raft)
actually does. Independent checkers verify the protocol's safety properties.

The design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Progress against its roadmap
is in [docs/STATUS.md](docs/STATUS.md).

## Principles

- **Deterministic.** Same scenario + same seed = bit-identical run, in any process. Virtual
  time is integer microseconds; nothing in the simulation reads the wall clock or sleeps.
- **No god's-eye view for nodes.** A protocol sees only its own state, delivered messages,
  its own drifting clock and its own random stream. It returns effects; it never acts.
- **Checked, not shown.** Safety invariants are re-derived from the trace by observers that
  share no code with the protocol. Planted bugs prove the checkers catch real violations.

## Quick start

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/). Nothing else, no network at
runtime.

```bash
uv sync                                   # create .venv with dev tools
uv run dslab run --seed 7 --trace --trace-kinds annotate,crash,partition,heal
uv run dslab run --seed 7 --crash-leader-at 2s --restart-at 4s --trace --trace-kinds annotate,crash,restart
uv run dslab sweep --seeds 0:200 --nemesis --drop 0.05 --dup 0.02
uv run dslab sweep --seeds 0:200 --nemesis --bug vote_twice     # watch the checker catch it
uv run dslab bugs                                                 # list planted bugs
```

## Development

```bash
make check      # ruff + mypy --strict + import-linter + fast tests
make test-sim   # long seed sweeps (slow)
```
