"""Raft driven directly as a state machine: inputs in, effects out. No World, no network."""

from __future__ import annotations

from dslab.core.effects import (
    Annotate,
    CancelTimer,
    Effect,
    PersistKV,
    Send,
    SetTimer,
)
from dslab.core.storage import DiskView
from dslab.protocols.raft import HardState, LogEntry, RaftConfig, RaftFactory, RaftNode, Role
from dslab.protocols.raft.log import RaftLog
from dslab.protocols.raft.messages import (
    AppendEntries,
    AppendEntriesResponse,
    RequestVote,
    RequestVoteResponse,
)
from dslab.protocols.raft.node import (
    ELECTION_TIMER,
    HARD_STATE_KEY,
    HEARTBEAT_TIMER,
    VOTE_RETRY_TIMER,
)
from tests.helpers import FakeContext

PEERS5 = ("n2", "n3", "n4", "n5")


EMPTY_DISK = DiskView()


def boot(
    node_id: str = "n1",
    peers: tuple[str, ...] = PEERS5,
    *,
    bugs: frozenset[str] = frozenset(),
    disk: DiskView = EMPTY_DISK,
) -> tuple[RaftNode, FakeContext, list[Effect]]:
    ctx = FakeContext(node_id, peers)
    node, effects = RaftFactory(RaftConfig(bugs=bugs)).boot(ctx, disk)
    assert isinstance(node, RaftNode)
    return node, ctx, effects


def sends(effects: list[Effect]) -> list[Send]:
    return [e for e in effects if isinstance(e, Send)]


def index_of(effects: list[Effect], kind: type) -> int:
    return next(i for i, e in enumerate(effects) if isinstance(e, kind))


def disk_from(effects: list[Effect], log: tuple[LogEntry, ...] = ()) -> DiskView:
    """What a node would find on disk after applying these effects."""
    kv: dict[str, object] = {}
    for e in effects:
        if isinstance(e, PersistKV):
            kv[e.key] = e.value
    return DiskView(tuple(sorted(kv.items())), log)


def make_leader(peers: tuple[str, ...] = ("n2", "n3")) -> tuple[RaftNode, FakeContext]:
    node, ctx, _ = boot(peers=peers)
    node.on_timer(ELECTION_TIMER, ctx)
    node.on_message("n2", RequestVoteResponse(1, True), ctx)
    assert node.role is Role.LEADER
    return node, ctx


# --------------------------------------------------------------------------- boot & election


def test_boot_arms_a_randomized_election_timer() -> None:
    node, _, effects = boot()
    timers = [e for e in effects if isinstance(e, SetTimer)]
    assert len(timers) == 1 and timers[0].name == ELECTION_TIMER
    assert 150_000 <= timers[0].after <= 300_000
    assert node.role is Role.FOLLOWER and node.term == 0


def test_election_timeout_starts_an_election() -> None:
    node, ctx, _ = boot()
    effects = node.on_timer(ELECTION_TIMER, ctx)
    assert node.role is Role.CANDIDATE and node.term == 1
    assert node.hard == HardState(1, "n1")
    assert index_of(effects, PersistKV) < index_of(effects, Send)  # durable before asking
    assert sorted(s.dst for s in sends(effects)) == list(PEERS5)
    assert {s.msg for s in sends(effects)} == {RequestVote(1, "n1", 0, 0)}
    assert {e.name for e in effects if isinstance(e, SetTimer)} == {ELECTION_TIMER,
                                                                     VOTE_RETRY_TIMER}


def test_majority_of_votes_makes_a_leader_that_heartbeats() -> None:
    node, ctx, _ = boot()
    node.on_timer(ELECTION_TIMER, ctx)
    assert node.on_message("n2", RequestVoteResponse(1, True), ctx) == []
    effects = node.on_message("n3", RequestVoteResponse(1, True), ctx)
    assert node.role is Role.LEADER
    assert CancelTimer(ELECTION_TIMER) in effects
    heartbeats = sends(effects)
    assert len(heartbeats) == 4
    assert all(isinstance(h.msg, AppendEntries) and h.msg.entries == () for h in heartbeats)
    assert SetTimer(HEARTBEAT_TIMER, 50_000) in effects


def test_single_node_cluster_elects_itself() -> None:
    node, ctx, _ = boot(peers=())
    node.on_timer(ELECTION_TIMER, ctx)
    assert node.role is Role.LEADER and node.term == 1


def test_vote_retry_only_targets_peers_that_have_not_answered() -> None:
    node, ctx, _ = boot()
    node.on_timer(ELECTION_TIMER, ctx)
    node.on_message("n2", RequestVoteResponse(1, False), ctx)
    node.on_message("n3", RequestVoteResponse(1, True), ctx)
    retry = node.on_timer(VOTE_RETRY_TIMER, ctx)
    assert sorted(s.dst for s in sends(retry)) == ["n4", "n5"]


# --------------------------------------------------------------------------- voting rules


def test_grants_one_vote_per_term_and_persists_before_replying() -> None:
    node, ctx, _ = boot()
    first = node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)
    assert node.hard == HardState(1, "n2")
    grant_persist = max(i for i, e in enumerate(first) if isinstance(e, PersistKV))
    assert grant_persist < index_of(first, Send)
    assert sends(first)[0].msg == RequestVoteResponse(1, True)
    second = node.on_message("n3", RequestVote(1, "n3", 0, 0), ctx)
    assert sends(second)[0].msg == RequestVoteResponse(1, False)
    # Re-asking by the same candidate (e.g. a retry or duplicate) is granted again.
    again = node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)
    assert sends(again)[0].msg == RequestVoteResponse(1, True)


def test_rejects_stale_term_without_resetting_timer() -> None:
    node, ctx, _ = boot()
    node.on_message("n2", RequestVote(3, "n2", 0, 0), ctx)
    effects = node.on_message("n3", RequestVote(2, "n3", 0, 0), ctx)
    assert effects == [Send("n3", RequestVoteResponse(3, False))]


def test_rejects_candidate_with_less_up_to_date_log() -> None:
    log = (LogEntry(1, 1, "a"), LogEntry(2, 2, "b"))
    node, ctx, _ = boot(disk=DiskView((), log))
    # Higher index but older last term: not up to date (§5.4.1 compares terms first).
    rejected = node.on_message("n2", RequestVote(3, "n2", 5, 1), ctx)
    assert sends(rejected)[0].msg == RequestVoteResponse(3, False)
    # Same last term, shorter log: not up to date.
    rejected = node.on_message("n3", RequestVote(3, "n3", 1, 2), ctx)
    assert sends(rejected)[0].msg == RequestVoteResponse(3, False)
    granted = node.on_message("n4", RequestVote(3, "n4", 2, 2), ctx)
    assert sends(granted)[0].msg == RequestVoteResponse(3, True)


def test_candidate_ignores_vote_grants_from_earlier_terms() -> None:
    node, ctx, _ = boot(peers=("n2", "n3"))
    node.on_timer(ELECTION_TIMER, ctx)  # term 1
    node.on_timer(ELECTION_TIMER, ctx)  # split vote, term 2
    node.on_message("n2", RequestVoteResponse(1, True), ctx)  # late grant for term 1
    assert node.role is Role.CANDIDATE


def test_vote_survives_restart() -> None:
    node, ctx, _ = boot()
    effects = node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)
    restarted, ctx2, _ = boot(disk=disk_from(effects))
    assert restarted.hard == HardState(1, "n2")
    again = restarted.on_message("n3", RequestVote(1, "n3", 0, 0), ctx2)
    assert sends(again)[0].msg == RequestVoteResponse(1, False)


# --------------------------------------------------------------------------- terms & leaders


def test_higher_term_makes_a_leader_step_down() -> None:
    node, ctx = make_leader()
    effects = node.on_message("n3", AppendEntries(5, "n3", 0, 0, (), 0), ctx)
    assert node.role is Role.FOLLOWER and node.term == 5 and node.hard.voted_for is None
    assert CancelTimer(HEARTBEAT_TIMER) in effects
    assert any(isinstance(e, SetTimer) and e.name == ELECTION_TIMER for e in effects)
    assert index_of(effects, PersistKV) == 0  # the new term is durable before anything else
    assert node.leader_hint == "n3"


def test_append_entries_from_current_leader_resets_timer_and_acks() -> None:
    node, ctx, _ = boot()
    effects = node.on_message("n2", AppendEntries(1, "n2", 0, 0, (), 0), ctx)
    assert any(isinstance(e, SetTimer) and e.name == ELECTION_TIMER for e in effects)
    assert sends(effects)[-1].msg == AppendEntriesResponse(1, True, 0)
    assert node.leader_hint == "n2"


def test_stale_append_entries_is_rejected_without_timer_reset() -> None:
    node, ctx, _ = boot()
    node.on_message("n2", RequestVote(4, "n2", 0, 0), ctx)
    effects = node.on_message("n3", AppendEntries(2, "n3", 0, 0, (), 0), ctx)
    assert effects == [Send("n3", AppendEntriesResponse(4, False, 0))]


def test_candidate_yields_to_a_same_term_leader() -> None:
    node, ctx, _ = boot()
    node.on_timer(ELECTION_TIMER, ctx)
    node.on_message("n2", AppendEntries(1, "n2", 0, 0, (), 0), ctx)
    assert node.role is Role.FOLLOWER and node.term == 1


def test_leader_match_index_is_monotonic() -> None:
    node, ctx = make_leader()
    node.match_index["n2"] = 3
    node.on_message("n2", AppendEntriesResponse(1, True, 1), ctx)  # stale, reordered ack
    assert node.match_index["n2"] == 3


# --------------------------------------------------------------------------- planted bugs


def test_bug_vote_twice() -> None:
    node, ctx, _ = boot(bugs=frozenset({"vote_twice"}))
    node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)
    second = node.on_message("n3", RequestVote(1, "n3", 0, 0), ctx)
    assert sends(second)[0].msg == RequestVoteResponse(1, True)


def test_bug_forget_vote_on_restart() -> None:
    node, ctx, _ = boot(bugs=frozenset({"forget_vote_on_restart"}))
    effects = node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)
    restarted, ctx2, _ = boot(bugs=frozenset({"forget_vote_on_restart"}),
                              disk=disk_from(effects))
    again = restarted.on_message("n3", RequestVote(1, "n3", 0, 0), ctx2)
    assert sends(again)[0].msg == RequestVoteResponse(1, True)


def test_bug_reply_before_persist_reorders_effects() -> None:
    node, ctx, _ = boot(bugs=frozenset({"reply_before_persist"}))
    node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)  # adopt term 1 first
    effects = node.on_message("n2", RequestVote(1, "n2", 0, 0), ctx)
    assert index_of(effects, Send) < index_of(effects, PersistKV)


def test_bug_count_stale_votes() -> None:
    node, ctx, _ = boot(peers=("n2", "n3"), bugs=frozenset({"count_stale_votes"}))
    node.on_timer(ELECTION_TIMER, ctx)
    node.on_timer(ELECTION_TIMER, ctx)
    node.on_message("n2", RequestVoteResponse(1, True), ctx)
    assert node.role is Role.LEADER  # won term 2 with a vote cast in term 1


def test_annotations_describe_beliefs() -> None:
    node, ctx = make_leader()
    view = node.view()
    assert (view.role, view.term, view.leader_hint) == ("leader", 1, "n1")
    events = [e.event for e in node.on_message("n2", RequestVote(2, "n2", 0, 0), ctx)
              if isinstance(e, Annotate)]
    assert events == ["stepped_down", "vote_granted"]


def test_raft_log_basics() -> None:
    log = RaftLog([LogEntry(1, 1, "a"), LogEntry(1, 2, "b"), LogEntry(3, 3, "c")])
    assert (log.last_index, log.last_term) == (3, 3)
    assert log.term_at(0) == 0 and log.term_at(2) == 1 and log.term_at(9) is None
    assert log.truncate_from(2) == 2 and log.last_index == 1
    log.append([LogEntry(2, 2, "x")])
    assert log.entries_from(1) == (LogEntry(1, 1, "a"), LogEntry(2, 2, "x"))


def test_hard_state_on_disk_is_the_boot_source() -> None:
    disk = DiskView(((HARD_STATE_KEY, HardState(7, "n4")),), ())
    node, _, effects = boot(disk=disk)
    assert node.hard == HardState(7, "n4") and node.role is Role.FOLLOWER
    booted = next(e for e in effects if isinstance(e, Annotate))
    assert dict(booted.fields)["term"] == 7
