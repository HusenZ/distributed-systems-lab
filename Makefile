.PHONY: check lint type arch test test-sim sweep

check: lint type arch test

lint:
	uv run ruff check src tests

type:
	uv run mypy

arch:
	uv run lint-imports

test:
	uv run pytest -m "not slow" -q

# Phase gates: 2000-seed chaos sweeps and planted-bug detection (~1 min on 8 cores)
test-sim:
	uv run pytest -m slow -q

sweep:
	uv run dslab sweep --seeds 0:2000 --hunt --max-down 2 --drop 0.05 --dup 0.02
