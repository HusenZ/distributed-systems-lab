"""Targeted fault schedules and a seeded random fault generator (nemesis).

Faults draw randomness only from their own PRNG streams, and resolve targets such as
"the current leader" at fire time, inside a step, so every run stays reproducible.
"""
