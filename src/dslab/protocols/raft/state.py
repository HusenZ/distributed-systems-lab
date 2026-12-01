from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from dslab.core.types import NodeId


class Role(StrEnum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass(frozen=True, slots=True)
class HardState:
    """Durable per Figure 2 (together with the log). Persisted before any dependent reply."""

    current_term: int = 0
    voted_for: NodeId | None = None


@dataclass(frozen=True, slots=True)
class LogEntry:
    term: int
    index: int
    command: object
