from __future__ import annotations

from dataclasses import dataclass, field

from dslab.core.types import Duration
from dslab.core.vtime import ms

# Planted bugs (mutation testing of the checkers). Each one is a real, classic mistake.
# They exist so the test suite can prove the invariant checkers detect real violations.
KNOWN_BUGS: dict[str, str] = {
    "vote_twice": "followers grant a second vote in the same term (ignore voted_for)",
    "forget_vote_on_restart": "voted_for is not made durable, so a restart forgets the vote",
    "reply_before_persist": "the vote reply is sent before voted_for is persisted",
    "count_stale_votes": "candidates count vote grants from earlier terms",
    "reset_timer_any_msg": "followers reset the election timer on any message (liveness bug)",
}


@dataclass(frozen=True, slots=True)
class RaftConfig:
    election_timeout_min: Duration = ms(150)
    election_timeout_max: Duration = ms(300)
    heartbeat_interval: Duration = ms(50)
    bugs: frozenset[str] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        if not 0 < self.election_timeout_min <= self.election_timeout_max:
            raise ValueError("need 0 < election_timeout_min <= election_timeout_max")
        if not 0 < self.heartbeat_interval < self.election_timeout_min:
            raise ValueError("heartbeat interval must be positive and below the election timeout")
        unknown = self.bugs - KNOWN_BUGS.keys()
        if unknown:
            raise ValueError(f"unknown planted bugs: {sorted(unknown)}")

    def has_bug(self, name: str) -> bool:
        return name in self.bugs
