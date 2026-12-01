"""Read-only observers: invariant checkers and metrics.

Observers see every step and have a god's-eye view, but they never schedule events, draw
random numbers, or mutate anything. Checkers re-derive facts from trace records and never
reuse protocol code: a checker that shares code with the implementation shares its bugs.
"""
