"""A seeded random fault generator, in the spirit of Jepsen's nemesis.

Each tick picks one action by weight (crash, restart, partition, one-way partition, heal,
crash point, targeted crash point) and schedules the next tick after an exponential delay.

* ``restart_delay_max``: crashed nodes are restarted after a short random delay, producing
  the fast crash-recovery cycles that expose durability bugs (a vote forgotten on restart).
* Targeted crash points: arm a crash point on a node that has a message of a given type
  (by default ``RequestVote``) in flight to it. Like Jepsen's nemesis, the adversary has a
  god's-eye view; nodes never do. It draws only from its
own PRNG stream. After ``stop_at`` it heals everything and restarts every node once, so
liveness can be checked after a period of chaos.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from dslab.core.events import EventKind
from dslab.core.rng import Rng
from dslab.core.types import Duration, NodeId, VTime
from dslab.core.vtime import ms
from dslab.faults.schedule import Restart
from dslab.faults.targets import Node
from dslab.network.envelope import Envelope
from dslab.network.topology import PartitionRule
from dslab.world.world import World


@dataclass(frozen=True, slots=True)
class NemesisConfig:
    mean_interval: Duration = ms(400)
    start_at: VTime = ms(500)
    stop_at: VTime | None = None
    max_down: int = 1  # cap on simultaneously crashed nodes; >= n allows total outages
    weight_crash: int = 3
    weight_restart: int = 4
    weight_partition: int = 2
    weight_one_way: int = 1
    weight_heal: int = 3
    weight_crash_point: int = 2
    weight_targeted_crash_point: int = 0
    targeted_msg_types: tuple[str, ...] = ("RequestVote",)
    max_crash_point_effects: int = 3
    restart_delay_max: Duration | None = None

    def __post_init__(self) -> None:
        if self.mean_interval <= 0:
            raise ValueError("mean_interval must be positive")
        if self.max_down < 0:
            raise ValueError("max_down must be >= 0")


@dataclass(slots=True, eq=False)
class Nemesis:
    """Mutable CONTROL payload. Lives in the event queue, so snapshots capture its RNG."""

    config: NemesisConfig
    rng: Rng
    rules_created: int = 0

    @classmethod
    def install(cls, world: World, config: NemesisConfig) -> Nemesis:
        nemesis = cls(config, world.stream("nemesis"))
        world.schedule_control(config.start_at, nemesis)
        return nemesis

    def apply(self, world: World) -> None:
        cfg = self.config
        if cfg.stop_at is not None and world.now >= cfg.stop_at:
            world.note(None, nemesis="stop", action="heal_all_and_restart")
            world.heal_all()
            for n in world.down_nodes():
                world.restart(n)
            return
        self._act(world)
        u = self.rng.random()
        delay = max(1, round(-cfg.mean_interval * math.log(1.0 - u)))
        world.schedule_control(world.now + delay, self)

    def _act(self, world: World) -> None:
        cfg = self.config
        actions = [
            ("crash", cfg.weight_crash),
            ("restart", cfg.weight_restart),
            ("partition", cfg.weight_partition),
            ("one_way", cfg.weight_one_way),
            ("heal", cfg.weight_heal),
            ("crash_point", cfg.weight_crash_point),
            ("targeted_crash_point", cfg.weight_targeted_crash_point),
        ]
        total = sum(w for _, w in actions)
        if total <= 0:
            return
        roll = self.rng.below(total)
        for name, weight in actions:
            if roll < weight:
                getattr(self, f"_do_{name}")(world)
                return
            roll -= weight

    def _room_to_crash(self, world: World) -> bool:
        armed = sum(1 for h in world.hosts.values() if h.is_up and h.crash_after is not None)
        return len(world.down_nodes()) + armed < self.config.max_down

    def _schedule_restart(self, world: World, node: NodeId, extra: Duration = 0) -> None:
        if self.config.restart_delay_max is not None:
            delay = self.rng.uniform_int(1, max(1, self.config.restart_delay_max))
            world.schedule_control(world.now + extra + delay, Restart(Node(node)))

    def _do_crash(self, world: World) -> None:
        up = world.up_nodes()
        if up and self._room_to_crash(world):
            node = self.rng.choice(up)
            world.crash(node, reason="nemesis")
            self._schedule_restart(world, node)

    def _do_restart(self, world: World) -> None:
        down = world.down_nodes()
        if down:
            world.restart(self.rng.choice(down))

    def _new_rule_id(self) -> str:
        self.rules_created += 1
        return f"nemesis-{self.rules_created}"

    def _do_partition(self, world: World) -> None:
        nodes = list(world.node_ids)
        if len(nodes) < 2:
            return
        self.rng.shuffle(nodes)
        cut = self.rng.uniform_int(1, len(nodes) - 1)
        rule = PartitionRule.between_groups(self._new_rule_id(), [nodes[:cut], nodes[cut:]])
        world.add_partition(rule)

    def _do_one_way(self, world: World) -> None:
        nodes = world.node_ids
        if len(nodes) < 2:
            return
        src, dst = self.rng.sample(nodes, 2)
        world.add_partition(PartitionRule.one_way(self._new_rule_id(), [(src, dst)]))

    def _do_heal(self, world: World) -> None:
        active = [r for r in world.network.topology.rule_ids() if r.startswith("nemesis-")]
        if active:
            world.remove_partition(self.rng.choice(active))

    def _arm(self, world: World, node: NodeId, extra: Duration = 0) -> None:
        k = self.rng.uniform_int(0, self.config.max_crash_point_effects)
        world.arm_crash_point(node, k)
        # The crash happens at the node's next activation; a restart that arrives while the
        # node is still up is a no-op, and the generic restart action covers the rest.
        self._schedule_restart(world, node, extra)

    def _do_crash_point(self, world: World) -> None:
        up = world.up_nodes()
        if up and self._room_to_crash(world):
            self._arm(world, self.rng.choice(up))

    def _do_targeted_crash_point(self, world: World) -> None:
        if not self._room_to_crash(world):
            return
        wanted = self.config.targeted_msg_types
        arrivals: dict[NodeId, VTime] = {}
        for ev in world.engine.pending_events():
            if ev.kind is not EventKind.DELIVER or ev.target is None:
                continue
            env = ev.payload
            if not isinstance(env, Envelope) or type(env.payload).__name__ not in wanted:
                continue
            host = world.host(ev.target)
            if host.is_up and host.crash_after is None:
                arrivals.setdefault(ev.target, ev.time)
        if arrivals:
            node = self.rng.choice(sorted(arrivals))
            self._arm(world, node, extra=arrivals[node] - world.now)
