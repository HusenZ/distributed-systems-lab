"""Latency models, sampled by inverse CDF from a single uniform draw.

Taking one uniform ``u`` per sample (instead of letting each model draw as many numbers as
it likes) keeps the number of RNG draws per message fixed. Changing a model or a
probability then changes *which* messages are affected without shifting every later sample.
Results are quantized to integer microseconds immediately.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import NormalDist

from dslab.core.types import Duration

_STANDARD_NORMAL = NormalDist()
_U_EPS = 1e-12


def _clamp_u(u: float) -> float:
    return min(max(u, _U_EPS), 1.0 - _U_EPS)


def _cap(value: Duration, cap: Duration | None) -> Duration:
    return value if cap is None else min(value, cap)


@dataclass(frozen=True, slots=True)
class Constant:
    delay: Duration

    def __post_init__(self) -> None:
        if self.delay < 0:
            raise ValueError("delay must be >= 0")

    def sample(self, u: float) -> Duration:
        return self.delay


@dataclass(frozen=True, slots=True)
class Uniform:
    """Uniform integer delay in [low, high]."""

    low: Duration
    high: Duration

    def __post_init__(self) -> None:
        if not 0 <= self.low <= self.high:
            raise ValueError("need 0 <= low <= high")

    def sample(self, u: float) -> Duration:
        span = self.high - self.low
        return self.low + min(int(u * (span + 1)), span)


@dataclass(frozen=True, slots=True)
class LogNormal:
    """Right-skewed delay: most messages near ``median``, occasional long ones."""

    median: Duration
    sigma: float
    cap: Duration | None = None

    def __post_init__(self) -> None:
        if self.median <= 0 or self.sigma < 0:
            raise ValueError("need median > 0 and sigma >= 0")

    def sample(self, u: float) -> Duration:
        z = _STANDARD_NORMAL.inv_cdf(_clamp_u(u))
        return _cap(round(self.median * math.exp(self.sigma * z)), self.cap)


@dataclass(frozen=True, slots=True)
class Pareto:
    """Heavy-tailed delay with minimum ``scale``. Smaller ``alpha`` = heavier tail."""

    scale: Duration
    alpha: float
    cap: Duration | None = None

    def __post_init__(self) -> None:
        if self.scale <= 0 or self.alpha <= 0:
            raise ValueError("need scale > 0 and alpha > 0")

    def sample(self, u: float) -> Duration:
        return _cap(round(self.scale / (1.0 - _clamp_u(u)) ** (1.0 / self.alpha)), self.cap)


type LatencyModel = Constant | Uniform | LogNormal | Pareto
