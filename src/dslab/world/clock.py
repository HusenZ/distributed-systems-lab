"""Per-node local clocks with constant rate drift, in pure integer arithmetic."""

from __future__ import annotations

from dataclasses import dataclass

from dslab.core.types import Duration, VTime

PPM = 1_000_000


@dataclass(frozen=True, slots=True)
class LocalClock:
    """``drift_ppm > 0`` means the clock runs fast: local timers expire early in virtual time.

    local_time(vt) = offset + vt * (1e6 + drift) / 1e6
    """

    drift_ppm: int = 0
    offset_us: int = 0

    def __post_init__(self) -> None:
        if not -PPM // 2 < self.drift_ppm < PPM // 2:
            raise ValueError("|drift_ppm| must be below 500000")

    def local_time(self, vt: VTime) -> int:
        return self.offset_us + (vt * (PPM + self.drift_ppm)) // PPM

    def to_virtual(self, local_duration: Duration) -> Duration:
        """Virtual µs until ``local_duration`` µs have elapsed on this clock (rounded up)."""
        if local_duration < 0:
            raise ValueError("duration must be >= 0")
        rate = PPM + self.drift_ppm
        return -((-local_duration * PPM) // rate)
