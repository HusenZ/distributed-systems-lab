"""Decides the fate of every message: drop, duplicate, delay, deliver."""

from __future__ import annotations

from dataclasses import replace

from dslab.core.engine import Engine
from dslab.core.events import EventKind
from dslab.core.rng import Rng
from dslab.core.trace import RecordKind
from dslab.core.types import MessageId, NodeId, VTime
from dslab.network.envelope import Envelope
from dslab.network.policy import LinkPolicy
from dslab.network.topology import Topology

MIN_LATENCY = 1  # µs: a message is never delivered at the instant it was sent


class Network:
    """Message fate. Delivery itself (and the delivery-time partition check) is the world's job.

    Exactly four random draws are taken per message, whatever happens to it, so that changing
    one probability does not shift every later latency sample (see network/latency.py).
    """

    __slots__ = (
        "_last_delivery",
        "_next_msg_id",
        "_rng",
        "check_at_delivery",
        "check_at_send",
        "topology",
    )

    def __init__(
        self,
        topology: Topology,
        rng: Rng,
        *,
        check_at_send: bool = True,
        check_at_delivery: bool = True,
    ) -> None:
        self.topology = topology
        self._rng = rng
        self.check_at_send = check_at_send
        self.check_at_delivery = check_at_delivery
        self._next_msg_id: MessageId = 1
        self._last_delivery: dict[tuple[NodeId, NodeId], VTime] = {}

    def _new_id(self) -> MessageId:
        mid = self._next_msg_id
        self._next_msg_id += 1
        return mid

    def _delivery_time(
        self, policy: LinkPolicy, src: NodeId, dst: NodeId, now: VTime, u: float
    ) -> VTime:
        at = now + max(MIN_LATENCY, policy.latency.sample(u))
        if policy.fifo:
            at = max(at, self._last_delivery.get((src, dst), 0) + 1)
            self._last_delivery[(src, dst)] = at
        return at

    def submit(
        self,
        engine: Engine,
        src: NodeId,
        src_incarnation: int,
        dst: NodeId,
        payload: object,
        lamport: int,
    ) -> MessageId:
        rng = self._rng
        r_drop, r_lat, r_dup, r_dup_lat = rng.random(), rng.random(), rng.random(), rng.random()
        msg_id = self._new_id()
        msg_type = type(payload).__name__
        now = engine.now

        if self.check_at_send and not self.topology.link_up(src, dst):
            engine.record(RecordKind.DROP, src, msg_id=msg_id, src=src, dst=dst,
                          msg_type=msg_type, reason="partition_at_send")
            return msg_id

        policy = self.topology.policy(src, dst)
        if r_drop < policy.drop_prob:
            engine.record(RecordKind.DROP, src, msg_id=msg_id, src=src, dst=dst,
                          msg_type=msg_type, reason="loss")
            return msg_id

        deliver_at = self._delivery_time(policy, src, dst, now, r_lat)
        env = Envelope(msg_id, src, dst, src_incarnation, now, deliver_at, payload, None, lamport)
        engine.schedule(deliver_at, EventKind.DELIVER, dst, env)
        engine.record(RecordKind.SEND, src, msg_id=msg_id, src=src, dst=dst, msg_type=msg_type,
                      deliver_at=deliver_at, msg=payload)

        if r_dup < policy.dup_prob:
            dup_at = self._delivery_time(policy, src, dst, now, r_dup_lat)
            dup = replace(env, msg_id=self._new_id(), deliver_at=dup_at, duplicate_of=msg_id)
            engine.schedule(dup_at, EventKind.DELIVER, dst, dup)
            engine.record(RecordKind.DUPLICATE, src, msg_id=dup.msg_id, duplicate_of=msg_id,
                          src=src, dst=dst, msg_type=msg_type, deliver_at=dup_at)
        return msg_id

    def fingerprint(self) -> object:
        return (
            "network",
            self._rng,
            self._next_msg_id,
            tuple(sorted(self._last_delivery.items())),
            self.check_at_send,
            self.check_at_delivery,
            self.topology.fingerprint(),
        )
