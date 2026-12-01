"""Helpers for integer-microsecond virtual time."""

from decimal import Decimal, InvalidOperation

from dslab.core.types import Duration, VTime

US: Duration = 1
MS: Duration = 1_000
S: Duration = 1_000_000

# Longest suffix first: "ms" and "us" both end in "s".
_UNITS: tuple[tuple[str, int], ...] = (("us", US), ("µs", US), ("ms", MS), ("s", S))


def us(n: int) -> Duration:
    return int(n)


def ms(n: int | float) -> Duration:
    """Milliseconds to microseconds. Floats are only accepted for configuration values."""
    return round(n * MS)


def s(n: int | float) -> Duration:
    """Seconds to microseconds."""
    return round(n * S)


def parse_duration(text: str) -> Duration:
    """Parse ``"150ms"``, ``"2s"``, ``"1.5ms"`` or ``"500us"`` exactly (no float rounding)."""
    t = text.strip()
    for suffix, factor in _UNITS:
        if t.endswith(suffix):
            number = t[: -len(suffix)].strip()
            try:
                value = Decimal(number) * factor
            except InvalidOperation as exc:
                raise ValueError(f"invalid duration: {text!r}") from exc
            if value != value.to_integral_value():
                raise ValueError(f"duration {text!r} is finer than 1µs")
            if value < 0:
                raise ValueError(f"duration {text!r} is negative")
            return int(value)
    raise ValueError(f"duration {text!r} needs a unit: us, ms or s")


def format_vtime(t: VTime) -> str:
    """Render as seconds with microsecond precision, e.g. ``"1.234567s"``."""
    sign = "-" if t < 0 else ""
    t = abs(t)
    return f"{sign}{t // S}.{t % S:06d}s"
