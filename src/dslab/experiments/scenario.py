"""An in-code description of one experiment, and how to build a World from it."""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from dslab.core.engine import TiePolicy
from dslab.core.rng import Rng
from dslab.core.types import Duration, NodeId
from dslab.core.vtime import ms, s
from dslab.faults.nemesis import Nemesis, NemesisConfig
from dslab.faults.schedule import ScheduledFault, install
from dslab.network.latency import LogNormal
from dslab.network.policy import LinkPolicy
from dslab.protocols.base import ProtocolFactory
from dslab.protocols.raft import RaftConfig, RaftFactory
from dslab.protocols.toy.flood import FloodConfig, FloodFactory
from dslab.protocols.toy.ping import PingConfig, PingFactory
from dslab.world.world import World, WorldConfig

PROTOCOLS = ("raft", "ping", "flood")


def default_link() -> LinkPolicy:
    return LinkPolicy(latency=LogNormal(median=ms(5), sigma=0.5, cap=ms(200)))


@dataclass(frozen=True)
class Scenario:
    protocol: str = "raft"
    nodes: int = 5
    seed: int = 0
    duration: Duration = s(10)
    link: LinkPolicy = field(default_factory=default_link)
    tie_policy: TiePolicy = TiePolicy.FIFO
    max_clock_drift_ppm: int = 0
    raft: RaftConfig = field(default_factory=RaftConfig)
    ping: PingConfig = field(default_factory=PingConfig)
    flood: FloodConfig = field(default_factory=FloodConfig)
    faults: tuple[ScheduledFault, ...] = ()
    nemesis: NemesisConfig | None = None
    stop_on_violation: bool = True
    hash_trace: bool = True

    def __post_init__(self) -> None:
        if self.protocol not in PROTOCOLS:
            raise ValueError(f"unknown protocol {self.protocol!r}; choose from {PROTOCOLS}")
        if self.nodes < 1:
            raise ValueError("need at least one node")
        if self.duration <= 0:
            raise ValueError("duration must be positive")

    def with_seed(self, seed: int) -> Scenario:
        return replace(self, seed=seed)

    @property
    def node_ids(self) -> tuple[NodeId, ...]:
        return tuple(f"n{i}" for i in range(1, self.nodes + 1))

    def factory(self) -> ProtocolFactory:
        if self.protocol == "raft":
            return RaftFactory(self.raft)
        if self.protocol == "ping":
            return PingFactory(self.ping)
        return FloodFactory(self.flood)

    def clock_drifts(self) -> tuple[tuple[NodeId, int], ...]:
        if self.max_clock_drift_ppm == 0:
            return ()
        rng = Rng.for_stream(self.seed, "clock_drift")
        m = self.max_clock_drift_ppm
        return tuple((n, rng.uniform_int(-m, m)) for n in self.node_ids)


def build_world(scenario: Scenario) -> World:
    world = World(
        WorldConfig(
            node_ids=scenario.node_ids,
            seed=scenario.seed,
            default_link=scenario.link,
            tie_policy=scenario.tie_policy,
            clock_drift_ppm=scenario.clock_drifts(),
            hash_trace=scenario.hash_trace,
        ),
        scenario.factory(),
    )
    install(world, scenario.faults)
    if scenario.nemesis is not None:
        Nemesis.install(world, scenario.nemesis)
    return world
