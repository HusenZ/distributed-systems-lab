from __future__ import annotations

from dataclasses import dataclass

from dslab.core.types import MessageId, NodeId, VTime


@dataclass(frozen=True, slots=True)
class Envelope:
    """A message on the wire, with everything the network decided about it."""

    msg_id: MessageId
    src: NodeId
    dst: NodeId
    src_incarnation: int
    sent_at: VTime
    deliver_at: VTime
    payload: object
    duplicate_of: MessageId | None
    lamport: int  # sender's Lamport clock, for causal (space-time) visualization
