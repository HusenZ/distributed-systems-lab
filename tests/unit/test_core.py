from __future__ import annotations

from enum import StrEnum

import pytest

from dslab.core.codec import canonical
from dslab.core.engine import Engine, SchedulingError, StopReason, TiePolicy
from dslab.core.events import EventKind, EventState, ScheduledEvent
from dslab.core.queue import EventQueue
from dslab.core.rng import Rng, SplitMix64, derive_seed
from dslab.core.trace import RecordKind
from dslab.core.vtime import format_vtime, ms, parse_duration, s

# --------------------------------------------------------------------------- vtime


@pytest.mark.parametrize(
    ("text", "expected"),
    [("150ms", 150_000), ("2s", 2_000_000), ("1.5ms", 1500), ("500us", 500), ("7µs", 7),
     ("0.25s", 250_000), (" 3 ms ", 3000)],
)
def test_parse_duration(text: str, expected: int) -> None:
    assert parse_duration(text) == expected


@pytest.mark.parametrize("text", ["10", "1.0001ms", "-1s", "fast", "1.5us"])
def test_parse_duration_rejects(text: str) -> None:
    with pytest.raises(ValueError):
        parse_duration(text)


def test_format_vtime() -> None:
    assert format_vtime(s(2) + 345) == "2.000345s"
    assert ms(1.5) == 1500


# --------------------------------------------------------------------------- rng


def test_prng_known_answers() -> None:
    """Values cross-checked against the reference C implementations (prng.di.unimi.it)."""
    sm = SplitMix64(1234567)
    assert [sm.next_u64() for _ in range(5)] == [
        6457827717110365317, 3203168211198807973, 9817491932198370423,
        4593380528125082431, 16408922859458223821,
    ]
    r = Rng(42)
    assert [r.next_u64() for _ in range(5)] == [
        1546998764402558742, 6990951692964543102, 12544586762248559009,
        17057574109182124193, 18295552978065317476,
    ]


def test_derived_streams_are_stable_and_independent() -> None:
    assert derive_seed(7, "network") == derive_seed(7, "network")
    assert derive_seed(7, "network") != derive_seed(7, "faults")
    assert derive_seed(7, "node", "n1", 1) != derive_seed(7, "node", "n1", 2)
    # length-prefixing: ("ab", "c") must not collide with ("a", "bc")
    assert derive_seed(7, "ab", "c") != derive_seed(7, "a", "bc")
    assert derive_seed(7, 1) != derive_seed(7, "1")


def test_rng_state_round_trip() -> None:
    a = Rng(99)
    for _ in range(10):
        a.next_u64()
    b = Rng(0)
    b.setstate(a.getstate())
    assert [a.random() for _ in range(5)] == [b.random() for _ in range(5)]


def test_rng_ranges() -> None:
    r = Rng(3)
    values = [r.uniform_int(-2, 2) for _ in range(2000)]
    assert set(values) == {-2, -1, 0, 1, 2}
    floats = [r.random() for _ in range(2000)]
    assert all(0.0 <= f < 1.0 for f in floats)
    items = list(range(20))
    r.shuffle(items)
    assert sorted(items) == list(range(20))
    with pytest.raises(ValueError):
        r.below(0)


# --------------------------------------------------------------------------- queue


def _ev(time: int, seq: int) -> ScheduledEvent:
    return ScheduledEvent(time, 0, seq, EventKind.CONTROL, None, None)


def test_queue_orders_by_time_then_seq() -> None:
    q = EventQueue()
    events = [_ev(5, 0), _ev(1, 1), _ev(5, 2), _ev(1, 3)]
    for e in events:
        q.push(e)
    order = [q.pop() for _ in range(4)]
    assert [(e.time, e.seq) for e in order if e] == [(1, 1), (1, 3), (5, 0), (5, 2)]
    assert q.pop() is None


def test_queue_lazy_cancel_and_compaction() -> None:
    q = EventQueue()
    events = [_ev(i, i) for i in range(3000)]
    for e in events:
        q.push(e)
    for e in events[:2500]:
        assert q.cancel(e)
    assert not q.cancel(events[0])  # already cancelled
    assert len(q) == 500
    assert q.physical_size < 3000  # compaction happened
    popped = q.pop()
    assert popped is events[2500] and popped.state is EventState.FIRED
    assert not q.cancel(popped)  # fired events cannot be cancelled


# --------------------------------------------------------------------------- codec


class Color(StrEnum):
    RED = "red"


def test_canonical_is_order_independent_for_unordered_collections() -> None:
    a = {"n2": 1, "n1": 2}
    b = {"n1": 2, "n2": 1}
    assert canonical(a) == canonical(b)
    assert canonical(frozenset({"x", "y", "z"})) == canonical(frozenset({"z", "y", "x"}))


def test_canonical_distinguishes_types_and_structure() -> None:
    distinct = [1, "1", True, 1.0, (1,), [1], b"1", None, Color.RED, "red", ("a", "bc"),
                ("ab", "c")]
    encodings = [canonical(v) for v in distinct]
    assert len(set(encodings)) == len(distinct)


def test_canonical_rejects_unknown_objects() -> None:
    with pytest.raises(TypeError):
        canonical(object())


# --------------------------------------------------------------------------- engine


def _engine(**kwargs: object) -> tuple[Engine, list[tuple[int, object]]]:
    eng = Engine(**kwargs)  # type: ignore[arg-type]
    seen: list[tuple[int, object]] = []

    def handler(ev: ScheduledEvent) -> None:
        seen.append((eng.now, ev.payload))
        eng.record(RecordKind.NOTE, None, payload=ev.payload)

    eng.register_handler(EventKind.CONTROL, handler)
    return eng, seen


def test_engine_runs_in_time_order_and_advances_clock() -> None:
    eng, seen = _engine()
    eng.schedule(30, EventKind.CONTROL, None, "c")
    eng.schedule(10, EventKind.CONTROL, None, "a")
    eng.schedule(10, EventKind.CONTROL, None, "b")
    result = eng.run_until(20)
    assert seen == [(10, "a"), (10, "b")]
    assert result.reason is StopReason.TIME_REACHED
    assert eng.now == 20  # clock advanced to the bound even though nothing ran at 20
    eng.run_until(100)
    assert seen[-1] == (30, "c")


def test_engine_refuses_the_past() -> None:
    eng, _ = _engine()
    eng.run_until(50)
    with pytest.raises(SchedulingError):
        eng.schedule(49, EventKind.CONTROL, None, "late")
    with pytest.raises(SchedulingError):
        eng.run_until(10)


def test_engine_max_steps_and_predicate() -> None:
    eng, seen = _engine()
    for i in range(10):
        eng.schedule(i, EventKind.CONTROL, None, i)
    assert eng.run_until(100, max_steps=3).reason is StopReason.MAX_STEPS
    assert eng.now == 2  # stays at the last executed event
    result = eng.run_until(100, stop=lambda: len(seen) >= 6)
    assert result.reason is StopReason.PREDICATE and len(seen) == 6


def test_engine_advance_clock_cannot_skip_events() -> None:
    eng, _ = _engine()
    eng.schedule(10, EventKind.CONTROL, None, "x")
    eng.advance_clock(10)
    with pytest.raises(SchedulingError):
        eng.advance_clock(11)


def test_records_only_inside_steps() -> None:
    eng, _ = _engine()
    with pytest.raises(RuntimeError):
        eng.record(RecordKind.NOTE, None)


def test_trace_hash_reflects_history() -> None:
    def run(payloads: list[str]) -> str | None:
        eng, _ = _engine()
        for i, p in enumerate(payloads):
            eng.schedule(i, EventKind.CONTROL, None, p)
        eng.run_until(100)
        return eng.trace_hash

    assert run(["a", "b"]) == run(["a", "b"])
    assert run(["a", "b"]) != run(["b", "a"])


def test_perturb_tiebreak_is_seeded() -> None:
    def order(seed: int) -> list[object]:
        eng, seen = _engine(tie_policy=TiePolicy.PERTURB, tiebreak_rng=Rng(seed))
        for i in range(20):
            eng.schedule(5, EventKind.CONTROL, None, i)
        eng.run_until(10)
        return [p for _, p in seen]

    assert order(1) == order(1)
    assert order(1) != order(2)
    assert sorted(order(1)) == list(range(20))  # type: ignore[type-var]
    with pytest.raises(ValueError):
        Engine(tie_policy=TiePolicy.PERTURB)
