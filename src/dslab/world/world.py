"""The World: engine + network + node hosts, and the rules that connect them.

Every mutation happens inside an engine step: message delivery, timer expiry, a fault, or a
control callback. External code schedules events; it never mutates the world directly.
"""

from __future__ import annotations

import copy
from collections.abc import Sequence
from dataclasses import dataclass, field

from dslab.core.codec import digest
from dslab.core.effects import (
    Annotate,
    CancelTimer,
    Effect,
    PersistKV,
    PersistLogAppend,
    PersistLogTruncate,
    Send,
    SetTimer,
)
from dslab.core.engine import Engine, RunResult, StopCondition, TiePolicy
from dslab.core.events import EventKind, ScheduledEvent
from dslab.core.rng import Rng, derive_seed
from dslab.core.trace import RecordKind
from dslab.core.types import Duration, NodeId, VTime
from dslab.network.envelope import Envelope
from dslab.network.network import Network
from dslab.network.policy import LinkPolicy
from dslab.network.topology import PartitionRule, Topology
from dslab.protocols.base import NodeView, ProtocolFactory
from dslab.world.actions import (
    AddPartition,
    ArmCrashPoint,
    ControlAction,
    CrashNode,
    FaultAction,
    HealAll,
    RemovePartition,
    RestartNode,
    SetClockDrift,
    SetDefaultLinkPolicy,
    SetLinkPolicy,
    StartNode,
)
from dslab.world.clock import LocalClock
from dslab.world.node_host import HostContext, NodeHost, NodeStatus, TimerFire, TimerHandle


class ProtocolError(Exception):
    """A protocol emitted an effect the host cannot honour (e.g. sending to itself)."""


@dataclass(frozen=True, slots=True)
class WorldConfig:
    node_ids: tuple[NodeId, ...]
    seed: int
    default_link: LinkPolicy = field(default_factory=LinkPolicy)
    tie_policy: TiePolicy = TiePolicy.FIFO
    check_at_send: bool = True
    check_at_delivery: bool = True
    clock_drift_ppm: tuple[tuple[NodeId, int], ...] = ()
    hash_trace: bool = True
    auto_start: bool = True  # schedule StartNode for every node at t=0

    def __post_init__(self) -> None:
        if not self.node_ids:
            raise ValueError("a world needs at least one node")
        if len(set(self.node_ids)) != len(self.node_ids):
            raise ValueError("node ids must be unique")


class World:
    def __init__(self, config: WorldConfig, factory: ProtocolFactory) -> None:
        self.config = config
        self.factory = factory
        seed = config.seed
        perturb = config.tie_policy is TiePolicy.PERTURB
        tiebreak = Rng.for_stream(seed, "tiebreak") if perturb else None
        self.engine = Engine(
            tie_policy=config.tie_policy, tiebreak_rng=tiebreak, hash_trace=config.hash_trace
        )
        node_ids = tuple(sorted(config.node_ids))
        self.network = Network(
            Topology(node_ids, config.default_link),
            Rng.for_stream(seed, "network"),
            check_at_send=config.check_at_send,
            check_at_delivery=config.check_at_delivery,
        )
        self.fault_rng = Rng.for_stream(seed, "faults")
        drift = dict(config.clock_drift_ppm)
        self.hosts: dict[NodeId, NodeHost] = {}
        for nid in node_ids:
            peers = tuple(p for p in node_ids if p != nid)
            self.hosts[nid] = NodeHost(nid, peers, LocalClock(drift.get(nid, 0)))
        self.engine.register_handler(EventKind.DELIVER, self._on_deliver)
        self.engine.register_handler(EventKind.TIMER, self._on_timer)
        self.engine.register_handler(EventKind.FAULT, self._on_fault)
        self.engine.register_handler(EventKind.CONTROL, self._on_control)
        if config.auto_start:
            for nid in node_ids:
                self.schedule_fault(0, StartNode(nid))

    # ================================================================== inspection
    @property
    def now(self) -> VTime:
        return self.engine.now

    @property
    def node_ids(self) -> tuple[NodeId, ...]:
        return tuple(self.hosts)

    def host(self, node_id: NodeId) -> NodeHost:
        return self.hosts[node_id]

    def up_nodes(self) -> tuple[NodeId, ...]:
        return tuple(n for n, h in self.hosts.items() if h.is_up)

    def down_nodes(self) -> tuple[NodeId, ...]:
        return tuple(n for n, h in self.hosts.items() if not h.is_up)

    def view(self, node_id: NodeId) -> NodeView | None:
        p = self.hosts[node_id].protocol
        return p.view() if p is not None else None

    def views(self) -> dict[NodeId, NodeView | None]:
        return {n: self.view(n) for n in self.hosts}

    def stream(self, *path: str | int) -> Rng:
        """A new independent PRNG stream for a higher-layer component (nemesis, workload)."""
        return Rng.for_stream(self.config.seed, "ext", *path)

    # ================================================================== scheduling (any time)
    def schedule_fault(self, at: VTime, action: FaultAction) -> ScheduledEvent:
        target = getattr(action, "node", None)
        return self.engine.schedule(at, EventKind.FAULT, target, action)

    def schedule_control(self, at: VTime, action: ControlAction) -> ScheduledEvent:
        return self.engine.schedule(at, EventKind.CONTROL, None, action)

    # ================================================================== running
    def step(self) -> bool:
        return self.engine.step() is not None

    def run_until(
        self, until: VTime, *, max_steps: int | None = None, stop: StopCondition | None = None
    ) -> RunResult:
        return self.engine.run_until(until, max_steps=max_steps, stop=stop)

    def run_for(
        self, duration: Duration, *, max_steps: int | None = None, stop: StopCondition | None = None
    ) -> RunResult:
        return self.run_until(self.now + duration, max_steps=max_steps, stop=stop)

    # ================================================================== mutations (in a step)
    def _require_step(self) -> None:
        if not self.engine.in_step:
            raise RuntimeError("world mutations must happen inside a step (schedule an event)")

    def note(self, node: NodeId | None, **fields: object) -> None:
        """Record a free-form trace note from a higher layer (inside a step)."""
        self.engine.record(RecordKind.NOTE, node, **fields)

    def crash(self, node_id: NodeId, reason: str = "fault") -> bool:
        self._require_step()
        host = self.hosts[node_id]
        if not host.is_up:
            return False
        for handle in host.timers.values():
            self.engine.cancel(handle.event)
        host.timers.clear()
        host.status = NodeStatus.DOWN
        host.protocol = None
        host.ctx = None
        host.crash_after = None
        host.stats.crashes += 1
        self.engine.record(RecordKind.CRASH, node_id, incarnation=host.incarnation, reason=reason)
        return True

    def restart(self, node_id: NodeId) -> bool:
        self._require_step()
        host = self.hosts[node_id]
        if host.is_up:
            return False
        self._boot(host)
        return True

    def arm_crash_point(self, node_id: NodeId, after_effects: int) -> bool:
        self._require_step()
        if after_effects < 0:
            raise ValueError("after_effects must be >= 0")
        host = self.hosts[node_id]
        if not host.is_up:
            return False
        host.crash_after = after_effects
        self.engine.record(RecordKind.CRASH_POINT_ARMED, node_id, after_effects=after_effects)
        return True

    def add_partition(self, rule: PartitionRule) -> None:
        self._require_step()
        self.network.topology.add_rule(rule)
        self.engine.record(RecordKind.PARTITION, None, rule_id=rule.rule_id,
                           blocked=tuple(sorted(rule.blocked)))

    def remove_partition(self, rule_id: str) -> bool:
        self._require_step()
        if not self.network.topology.has_rule(rule_id):
            return False
        self.network.topology.remove_rule(rule_id)
        self.engine.record(RecordKind.HEAL, None, rule_id=rule_id)
        return True

    def heal_all(self) -> None:
        self._require_step()
        for rule_id in self.network.topology.rule_ids():
            self.remove_partition(rule_id)

    def set_link_policy(self, src: NodeId, dst: NodeId, policy: LinkPolicy | None) -> None:
        self._require_step()
        self.network.topology.set_policy(src, dst, policy)
        self.engine.record(RecordKind.LINK_POLICY, None, src=src, dst=dst, policy=policy)

    def set_default_link_policy(self, policy: LinkPolicy) -> None:
        self._require_step()
        self.network.topology.set_default_policy(policy)
        self.engine.record(RecordKind.LINK_POLICY, None, src=None, dst=None, policy=policy)

    def set_clock_drift(self, node_id: NodeId, drift_ppm: int) -> None:
        """Change the clock *rate*. The offset is adjusted so local time stays continuous."""
        self._require_step()
        host = self.hosts[node_id]
        local_now = host.clock.local_time(self.now)
        rebased = LocalClock(drift_ppm, 0)
        host.clock = LocalClock(drift_ppm, local_now - rebased.local_time(self.now))
        self.engine.record(RecordKind.CLOCK_DRIFT, node_id, drift_ppm=drift_ppm)

    # ================================================================== event handlers
    def _on_fault(self, ev: ScheduledEvent) -> None:
        action = ev.payload
        match action:
            case StartNode(node=n):
                host = self.hosts[n]
                if not host.is_up:
                    self._boot(host)
            case CrashNode(node=n):
                self.crash(n)
            case RestartNode(node=n):
                self.restart(n)
            case ArmCrashPoint(node=n, after_effects=k):
                self.arm_crash_point(n, k)
            case AddPartition(rule=rule):
                self.add_partition(rule)
            case RemovePartition(rule_id=rid):
                self.remove_partition(rid)
            case HealAll():
                self.heal_all()
            case SetLinkPolicy(src=s, dst=d, policy=p):
                self.set_link_policy(s, d, p)
            case SetDefaultLinkPolicy(policy=p):
                self.set_default_link_policy(p)
            case SetClockDrift(node=n, drift_ppm=d):
                self.set_clock_drift(n, d)
            case _:
                raise TypeError(f"unknown fault action {action!r}")

    def _on_control(self, ev: ScheduledEvent) -> None:
        action = ev.payload
        apply = getattr(action, "apply", None)
        if apply is None:
            raise TypeError(f"CONTROL payload {action!r} has no apply(world)")
        apply(self)

    def _on_deliver(self, ev: ScheduledEvent) -> None:
        env = ev.payload
        assert isinstance(env, Envelope)
        host = self.hosts[env.dst]
        msg_type = type(env.payload).__name__
        if not host.is_up:
            self.engine.record(RecordKind.DROP, env.dst, msg_id=env.msg_id, src=env.src,
                               dst=env.dst, msg_type=msg_type, reason="dst_down")
            return
        if self.network.check_at_delivery and not self.network.topology.link_up(env.src, env.dst):
            self.engine.record(RecordKind.DROP, env.dst, msg_id=env.msg_id, src=env.src,
                               dst=env.dst, msg_type=msg_type, reason="partition_in_flight")
            return
        host.lamport = max(host.lamport, env.lamport) + 1
        host.stats.messages_received += 1
        self.engine.record(RecordKind.DELIVER, env.dst, msg_id=env.msg_id, src=env.src,
                           dst=env.dst, msg_type=msg_type, sent_at=env.sent_at)
        assert host.protocol is not None and host.ctx is not None
        effects = host.protocol.on_message(env.src, env.payload, host.ctx)
        self._apply_effects(host, effects)

    def _on_timer(self, ev: ScheduledEvent) -> None:
        fire = ev.payload
        assert isinstance(fire, TimerFire)
        host = self.hosts[fire.node]
        handle = host.timers.get(fire.name)
        # Crash cancels timers, so a stale incarnation should never get here; double-check.
        if not host.is_up or fire.incarnation != host.incarnation or handle is None \
                or handle.event is not ev:
            self.engine.record(RecordKind.TIMER, fire.node, name=fire.name, stale=True)
            return
        if self.now < handle.deadline:
            # Lazy reset: the deadline moved later; re-arm once instead of on every reset.
            handle.event = self.engine.schedule(handle.deadline, EventKind.TIMER, fire.node, fire)
            return
        del host.timers[fire.name]
        self.engine.record(RecordKind.TIMER, fire.node, name=fire.name, stale=False)
        assert host.protocol is not None and host.ctx is not None
        effects = host.protocol.on_timer(fire.name, host.ctx)
        self._apply_effects(host, effects)

    # ================================================================== host mechanics
    def _boot(self, host: NodeHost) -> None:
        first_boot = host.incarnation == 0
        host.incarnation += 1
        host.status = NodeStatus.UP
        host.stats.boots += 1
        rng = Rng(derive_seed(self.config.seed, "node", host.node_id, host.incarnation))
        host.ctx = HostContext(host, rng, self.engine.current_time)
        kind = RecordKind.NODE_START if first_boot else RecordKind.RESTART
        self.engine.record(kind, host.node_id, incarnation=host.incarnation)
        protocol, effects = self.factory.boot(host.ctx, host.disk.view())
        host.protocol = protocol
        self._apply_effects(host, effects)

    def _apply_effects(self, host: NodeHost, effects: Sequence[Effect]) -> None:
        crash_after = host.crash_after
        host.crash_after = None
        for i, effect in enumerate(effects):
            if crash_after is not None and i >= crash_after:
                break
            self._apply_effect(host, effect)
        if crash_after is not None:
            applied = min(crash_after, len(effects))
            self.crash(host.node_id, reason=f"crash_point:{applied}/{len(effects)}")

    def _apply_effect(self, host: NodeHost, effect: Effect) -> None:
        nid = host.node_id
        match effect:
            case Send(dst=dst, msg=msg):
                if dst == nid:
                    raise ProtocolError(f"{nid} tried to send to itself")
                if dst not in self.hosts:
                    raise ProtocolError(f"{nid} sent to unknown node {dst!r}")
                host.lamport += 1
                host.stats.messages_sent += 1
                self.network.submit(self.engine, nid, host.incarnation, dst, msg, host.lamport)
            case SetTimer(name=name, after=after):
                self._set_timer(host, name, after)
            case CancelTimer(name=name):
                handle = host.timers.pop(name, None)
                if handle is not None:
                    self.engine.cancel(handle.event)
            case PersistKV(key=key, value=value):
                host.disk.put(key, value)
                self.engine.record(RecordKind.PERSIST, nid, op="kv", key=key, value=value)
            case PersistLogAppend(records=records):
                first = host.disk.log_append(records)
                self.engine.record(RecordKind.PERSIST, nid, op="log_append", first_index=first,
                                   records=records)
            case PersistLogTruncate(from_index=idx):
                removed = host.disk.log_truncate(idx)
                self.engine.record(RecordKind.PERSIST, nid, op="log_truncate", from_index=idx,
                                   removed=removed)
            case Annotate(event=event, fields=fields):
                self.engine.record(RecordKind.ANNOTATE, nid, event=event, **dict(fields))
            case _:
                raise ProtocolError(f"unknown effect {effect!r}")

    def _set_timer(self, host: NodeHost, name: str, after_local: Duration) -> None:
        if after_local < 0:
            raise ProtocolError(f"{host.node_id}: timer {name!r} with negative duration")
        deadline = self.now + host.clock.to_virtual(after_local)
        handle = host.timers.get(name)
        if handle is not None:
            if handle.event.time <= deadline:
                handle.deadline = deadline  # lazy: the queued entry re-arms itself when it fires
                return
            self.engine.cancel(handle.event)
        fire = TimerFire(host.node_id, name, host.incarnation)
        event = self.engine.schedule(deadline, EventKind.TIMER, host.node_id, fire)
        host.timers[name] = TimerHandle(name, deadline, event)

    # ================================================================== snapshots
    def fingerprint(self) -> object:
        return (
            "world",
            self.config,
            self.engine.fingerprint(),
            self.network.fingerprint(),
            self.fault_rng,
            tuple(self.hosts[n].fingerprint() for n in self.hosts),
        )

    def state_hash(self) -> str:
        """Hash of the complete simulation state, including pending events and RNG states."""
        return digest(self.fingerprint())

    def snapshot(self) -> World:
        """A fully independent copy that continues exactly like this world would."""
        return copy.deepcopy(self)
