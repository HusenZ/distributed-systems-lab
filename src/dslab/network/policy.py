from __future__ import annotations

from dataclasses import dataclass, field

from dslab.core.vtime import ms
from dslab.network.latency import Constant, LatencyModel


@dataclass(frozen=True, slots=True)
class LinkPolicy:
    """How one directed link treats messages.

    Links are non-FIFO by default (UDP-like): reordering emerges from latency variance.
    ``fifo=True`` models a TCP-like ordered channel.
    """

    latency: LatencyModel = field(default_factory=lambda: Constant(ms(1)))
    drop_prob: float = 0.0
    dup_prob: float = 0.0
    fifo: bool = False

    def __post_init__(self) -> None:
        for name in ("drop_prob", "dup_prob"):
            p = getattr(self, name)
            if not 0.0 <= p <= 1.0:
                raise ValueError(f"{name} must be within [0, 1], got {p}")
