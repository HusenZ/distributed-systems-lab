"""The effect vocabulary: everything a protocol can ask its host to do.

Protocols are sans-IO state machines. They never send, sleep or write; they return a list
of effects, which the host applies strictly in emission order. A correct protocol emits a
``Persist*`` effect before any ``Send`` that depends on it (crash points test this).
"""

from __future__ import annotations

from dataclasses import dataclass

from dslab.core.types import Duration, NodeId


@dataclass(frozen=True, slots=True)
class Send:
    dst: NodeId
    msg: object


@dataclass(frozen=True, slots=True)
class SetTimer:
    """Arm (or re-arm) the named timer to fire after ``after`` µs of *local* clock time."""

    name: str
    after: Duration


@dataclass(frozen=True, slots=True)
class CancelTimer:
    name: str


@dataclass(frozen=True, slots=True)
class PersistKV:
    """Durably store ``value`` under ``key``. Values must be immutable."""

    key: str
    value: object


@dataclass(frozen=True, slots=True)
class PersistLogAppend:
    """Durably append records to the node's log (1-based indices)."""

    records: tuple[object, ...]


@dataclass(frozen=True, slots=True)
class PersistLogTruncate:
    """Durably delete log records with index >= ``from_index``."""

    from_index: int


@dataclass(frozen=True, slots=True)
class Annotate:
    """A semantic event from the node's own point of view (e.g. ``became_leader``).

    This is how observers and the UI learn what a node *believes*, without god's-eye
    inference. ``fields`` is kept sorted so encoding is canonical.
    """

    event: str
    fields: tuple[tuple[str, object], ...] = ()


def annotate(event: str, **fields: object) -> Annotate:
    return Annotate(event, tuple(sorted(fields.items())))


type Effect = (
    Send | SetTimer | CancelTimer | PersistKV | PersistLogAppend | PersistLogTruncate | Annotate
)
