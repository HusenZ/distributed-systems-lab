"""Deterministic pseudo-random numbers with independent, derivable streams.

Why not ``random.Random``? CPython only guarantees that ``random()`` produces the same
sequence across versions; ``randrange``, ``choice``, ``shuffle`` and ``gauss`` have changed
before. Our generator is a few lines, fully specified, and its state is four integers, so
snapshots are trivial.

* ``SplitMix64`` expands a 64-bit seed into generator state (as recommended by the
  xoshiro authors).
* ``Rng`` is xoshiro256** (Blackman & Vigna, 2018).
* ``derive_seed`` gives every component its own stream: adding a workload client must not
  change any network delay.
"""

from __future__ import annotations

import hashlib
from collections.abc import MutableSequence, Sequence

MASK64 = (1 << 64) - 1


def _rotl(x: int, k: int) -> int:
    return ((x << k) | (x >> (64 - k))) & MASK64


class SplitMix64:
    __slots__ = ("_x",)

    def __init__(self, seed: int) -> None:
        self._x = seed & MASK64

    def next_u64(self) -> int:
        self._x = (self._x + 0x9E3779B97F4A7C15) & MASK64
        z = self._x
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
        return z ^ (z >> 31)


def derive_seed(root: int, *path: str | int) -> int:
    """Derive an independent 64-bit seed for the stream named by ``path``.

    Uses BLAKE2b (never the builtin ``hash()``, which is randomized per process).
    """
    h = hashlib.blake2b(digest_size=8, person=b"dslab-rng")
    h.update((root & MASK64).to_bytes(8, "little"))
    for part in path:
        encoded = b"i" + str(part).encode() if isinstance(part, int) else b"s" + part.encode()
        h.update(len(encoded).to_bytes(4, "little"))
        h.update(encoded)
    return int.from_bytes(h.digest(), "little")


class Rng:
    """xoshiro256** generator. All draws are derived from ``next_u64``."""

    __slots__ = ("_s0", "_s1", "_s2", "_s3")

    def __init__(self, seed: int) -> None:
        sm = SplitMix64(seed)
        self._s0 = sm.next_u64()
        self._s1 = sm.next_u64()
        self._s2 = sm.next_u64()
        self._s3 = sm.next_u64()

    @classmethod
    def for_stream(cls, root: int, *path: str | int) -> Rng:
        return cls(derive_seed(root, *path))

    def next_u64(self) -> int:
        s0, s1, s2, s3 = self._s0, self._s1, self._s2, self._s3
        result = (_rotl((s1 * 5) & MASK64, 7) * 9) & MASK64
        t = (s1 << 17) & MASK64
        s2 ^= s0
        s3 ^= s1
        s1 ^= s2
        s0 ^= s3
        s2 ^= t
        s3 = _rotl(s3, 45)
        self._s0, self._s1, self._s2, self._s3 = s0, s1, s2, s3
        return result

    def random(self) -> float:
        """Uniform float in [0, 1) with 53 bits of precision."""
        return (self.next_u64() >> 11) * (1.0 / (1 << 53))

    def below(self, n: int) -> int:
        """Uniform integer in [0, n), without modulo bias (rejection sampling)."""
        if n <= 0:
            raise ValueError("n must be positive")
        limit = ((1 << 64) // n) * n
        while True:
            x = self.next_u64()
            if x < limit:
                return x % n

    def uniform_int(self, low: int, high: int) -> int:
        """Uniform integer in [low, high], inclusive."""
        if high < low:
            raise ValueError("high < low")
        return low + self.below(high - low + 1)

    def choice[T](self, items: Sequence[T]) -> T:
        if not items:
            raise IndexError("choice from empty sequence")
        return items[self.below(len(items))]

    def shuffle[T](self, items: MutableSequence[T]) -> None:
        """In-place Fisher-Yates shuffle."""
        for i in range(len(items) - 1, 0, -1):
            j = self.below(i + 1)
            items[i], items[j] = items[j], items[i]

    def sample[T](self, items: Sequence[T], k: int) -> list[T]:
        if not 0 <= k <= len(items):
            raise ValueError("sample size out of range")
        pool = list(items)
        self.shuffle(pool)
        return pool[:k]

    def getstate(self) -> tuple[int, int, int, int]:
        return (self._s0, self._s1, self._s2, self._s3)

    def setstate(self, state: tuple[int, int, int, int]) -> None:
        if not any(state):
            raise ValueError("xoshiro state must not be all zero")
        self._s0, self._s1, self._s2, self._s3 = (v & MASK64 for v in state)

    def __canonical__(self) -> object:
        return ("Rng", self.getstate())

    def __repr__(self) -> str:
        return f"Rng(state={self.getstate()})"
