"""The Raft state machine for one node: leader election, heartbeats, terms, step-down.

Rules implemented exactly as in Figure 2 of the extended Raft paper:

* Any RPC with a higher term: adopt it, clear voted_for, become follower, persist first.
* Grant a vote only if voted_for is empty (or already this candidate) AND the candidate's
  log is at least as up-to-date. Persist voted_for before the reply leaves.
* Reset the election timer ONLY when granting a vote, accepting AppendEntries from the
  current-term leader, or starting an election.
* Count only vote responses for the current term.
* Candidates retry RequestVote to peers that have not answered (the paper: "servers retry
  RPCs if they do not receive a response in a timely manner"), every heartbeat interval.
"""

from __future__ import annotations

from dslab.core.effects import CancelTimer, Effect, PersistKV, Send, SetTimer, annotate
from dslab.core.storage import DiskView
from dslab.core.types import NodeId
from dslab.protocols.base import NodeContext, NodeView, ProtocolFactory, ProtocolNode
from dslab.protocols.raft.config import RaftConfig
from dslab.protocols.raft.log import RaftLog
from dslab.protocols.raft.messages import (
    AppendEntries,
    AppendEntriesResponse,
    RequestVote,
    RequestVoteResponse,
)
from dslab.protocols.raft.state import HardState, LogEntry, Role

ELECTION_TIMER = "election"
HEARTBEAT_TIMER = "heartbeat"
VOTE_RETRY_TIMER = "vote_retry"
HARD_STATE_KEY = "raft/hard_state"


class RaftNode(ProtocolNode):
    def __init__(
        self,
        config: RaftConfig,
        node_id: NodeId,
        peers: tuple[NodeId, ...],
        hard: HardState,
        log: RaftLog,
    ) -> None:
        self.config = config
        self.node_id = node_id
        self.peers = peers
        # durable (mirrored on the simulated disk)
        self.hard = hard
        self.log = log
        # volatile: lost on crash
        self.role = Role.FOLLOWER
        self.leader_hint: NodeId | None = None
        self.votes: set[NodeId] = set()
        self.responded: set[NodeId] = set()  # peers that answered this term's RequestVote
        self.commit_index = 0
        self.last_applied = 0
        # volatile, leader only
        self.next_index: dict[NodeId, int] = {}
        self.match_index: dict[NodeId, int] = {}

    # ------------------------------------------------------------------ helpers
    @property
    def term(self) -> int:
        return self.hard.current_term

    @property
    def quorum(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _persist_hard_state(self) -> PersistKV:
        voted = self.hard.voted_for
        if self.config.has_bug("forget_vote_on_restart"):
            voted = None
        return PersistKV(HARD_STATE_KEY, HardState(self.hard.current_term, voted))

    def election_timer(self, ctx: NodeContext) -> SetTimer:
        cfg = self.config
        return SetTimer(
            ELECTION_TIMER, ctx.rng.uniform_int(cfg.election_timeout_min, cfg.election_timeout_max)
        )

    # ------------------------------------------------------------------ timers
    def on_timer(self, name: str, ctx: NodeContext) -> list[Effect]:
        if name == ELECTION_TIMER:
            return self._start_election(ctx)
        if name == HEARTBEAT_TIMER:
            return self._broadcast_heartbeats() if self.role is Role.LEADER else []
        if name == VOTE_RETRY_TIMER:
            return self._retry_votes() if self.role is Role.CANDIDATE else []
        raise ValueError(f"unknown timer {name!r}")

    def _start_election(self, ctx: NodeContext) -> list[Effect]:
        if self.role is Role.LEADER:
            return []
        self.hard = HardState(self.term + 1, self.node_id)
        self.role = Role.CANDIDATE
        self.leader_hint = None
        self.votes = {self.node_id}
        self.responded = {self.node_id}
        effects: list[Effect] = [
            self._persist_hard_state(),
            annotate("became_candidate", term=self.term),
            self.election_timer(ctx),
        ]
        if len(self.votes) >= self.quorum:  # single-node cluster
            effects.extend(self._become_leader())
            return effects
        effects.extend(self._request_votes(self.peers))
        return effects

    def _request_votes(self, peers: tuple[NodeId, ...]) -> list[Effect]:
        request = RequestVote(self.term, self.node_id, self.log.last_index, self.log.last_term)
        effects: list[Effect] = [Send(p, request) for p in peers]
        effects.append(SetTimer(VOTE_RETRY_TIMER, self.config.heartbeat_interval))
        return effects

    def _retry_votes(self) -> list[Effect]:
        return self._request_votes(tuple(p for p in self.peers if p not in self.responded))

    def _become_leader(self) -> list[Effect]:
        self.role = Role.LEADER
        self.leader_hint = self.node_id
        next_index = self.log.last_index + 1
        self.next_index = dict.fromkeys(self.peers, next_index)
        self.match_index = dict.fromkeys(self.peers, 0)
        effects: list[Effect] = [
            CancelTimer(ELECTION_TIMER),
            CancelTimer(VOTE_RETRY_TIMER),
            annotate("became_leader", term=self.term, votes=tuple(sorted(self.votes))),
        ]
        effects.extend(self._broadcast_heartbeats())
        return effects

    def _broadcast_heartbeats(self) -> list[Effect]:
        effects: list[Effect] = []
        for p in self.peers:
            prev = self.next_index[p] - 1
            prev_term = self.log.term_at(prev)
            assert prev_term is not None
            effects.append(
                Send(p, AppendEntries(self.term, self.node_id, prev, prev_term, (),
                                      self.commit_index))
            )
        effects.append(SetTimer(HEARTBEAT_TIMER, self.config.heartbeat_interval))
        return effects

    # ------------------------------------------------------------------ messages
    def on_message(self, src: NodeId, msg: object, ctx: NodeContext) -> list[Effect]:
        if not isinstance(msg, (RequestVote, RequestVoteResponse, AppendEntries,
                                AppendEntriesResponse)):
            raise TypeError(f"unexpected message {msg!r}")
        effects: list[Effect] = []
        if msg.term > self.term:
            effects.extend(self._adopt_term(msg.term, ctx, cause=type(msg).__name__))
        if self.config.has_bug("reset_timer_any_msg") and self.role is not Role.LEADER:
            effects.append(self.election_timer(ctx))
        match msg:
            case RequestVote():
                effects.extend(self._on_request_vote(src, msg, ctx))
            case RequestVoteResponse():
                effects.extend(self._on_vote_response(src, msg))
            case AppendEntries():
                effects.extend(self._on_append_entries(src, msg, ctx))
            case AppendEntriesResponse():
                effects.extend(self._on_append_response(src, msg))
        return effects

    def _adopt_term(self, new_term: int, ctx: NodeContext, cause: str) -> list[Effect]:
        old_role = self.role
        self.hard = HardState(new_term, None)
        self.role = Role.FOLLOWER
        self.leader_hint = None
        self.votes = set()
        self.responded = set()
        self.next_index = {}
        self.match_index = {}
        event = "term_changed" if old_role is Role.FOLLOWER else "stepped_down"
        effects: list[Effect] = [
            self._persist_hard_state(),
            annotate(event, term=new_term, from_role=old_role.value, cause=cause),
        ]
        if old_role is Role.LEADER:
            # Leaders keep no election timer; a follower must have one.
            effects.extend([CancelTimer(HEARTBEAT_TIMER), self.election_timer(ctx)])
        return effects

    def _on_request_vote(self, src: NodeId, msg: RequestVote, ctx: NodeContext) -> list[Effect]:
        if msg.term < self.term:
            return [Send(src, RequestVoteResponse(self.term, False))]
        voted_for = self.hard.voted_for
        may_vote = voted_for is None or voted_for == msg.candidate_id
        if self.config.has_bug("vote_twice") and self.role is Role.FOLLOWER:
            may_vote = True
        if not (may_vote and self.log.candidate_is_up_to_date(msg.last_log_term,
                                                               msg.last_log_index)):
            return [Send(src, RequestVoteResponse(self.term, False))]
        self.hard = HardState(self.term, msg.candidate_id)
        persist = self._persist_hard_state()
        reply = Send(src, RequestVoteResponse(self.term, True))
        ordered: list[Effect] = (
            [reply, persist] if self.config.has_bug("reply_before_persist") else [persist, reply]
        )
        return [
            *ordered,
            annotate("vote_granted", term=self.term, candidate=msg.candidate_id),
            self.election_timer(ctx),
        ]

    def _on_vote_response(self, src: NodeId, msg: RequestVoteResponse) -> list[Effect]:
        if self.role is not Role.CANDIDATE:
            return []
        if msg.term == self.term:
            self.responded.add(src)
        if not msg.vote_granted:
            return []
        if msg.term != self.term and not self.config.has_bug("count_stale_votes"):
            return []  # a grant from an earlier election is not a vote in this one
        self.votes.add(src)
        if len(self.votes) >= self.quorum:
            return self._become_leader()
        return []

    def _on_append_entries(
        self, src: NodeId, msg: AppendEntries, ctx: NodeContext
    ) -> list[Effect]:
        if msg.term < self.term:
            return [Send(src, AppendEntriesResponse(self.term, False, 0))]
        effects: list[Effect] = []
        if self.role is Role.CANDIDATE:
            self.role = Role.FOLLOWER
            self.votes = set()
            self.responded = set()
            effects.append(annotate("stepped_down", term=self.term, from_role="candidate",
                                    cause="leader_discovered"))
        elif self.role is Role.LEADER:
            # Two leaders in one term: impossible in correct Raft (Election Safety). Only
            # reachable with planted bugs; the observer flags it. Yield to keep running.
            self.role = Role.FOLLOWER
            self.next_index = {}
            self.match_index = {}
            effects.extend([
                CancelTimer(HEARTBEAT_TIMER),
                annotate("stepped_down", term=self.term, from_role="leader",
                         cause="conflicting_leader"),
            ])
        if self.leader_hint != msg.leader_id:
            self.leader_hint = msg.leader_id
            effects.append(annotate("leader_discovered", term=self.term, leader=msg.leader_id))
        effects.append(self.election_timer(ctx))
        if msg.entries:
            raise NotImplementedError("log replication is roadmap phase 5")
        success = self.log.term_at(msg.prev_log_index) == msg.prev_log_term
        match_index = msg.prev_log_index + len(msg.entries) if success else 0
        effects.append(Send(src, AppendEntriesResponse(self.term, success, match_index)))
        return effects

    def _on_append_response(self, src: NodeId, msg: AppendEntriesResponse) -> list[Effect]:
        if self.role is not Role.LEADER or msg.term != self.term or not msg.success:
            return []
        if msg.match_index > self.match_index[src]:
            self.match_index[src] = msg.match_index
            self.next_index[src] = max(self.next_index[src], msg.match_index + 1)
        return []

    # ------------------------------------------------------------------ introspection
    def view(self) -> NodeView:
        return NodeView(
            role=self.role.value,
            term=self.term,
            leader_hint=self.leader_hint,
            details=(
                ("voted_for", self.hard.voted_for),
                ("votes", tuple(sorted(self.votes))),
                ("log_length", self.log.last_index),
                ("commit_index", self.commit_index),
            ),
        )

    def debug_state(self) -> object:
        return (
            "raft",
            self.hard,
            self.log,
            self.role,
            self.leader_hint,
            frozenset(self.votes),
            frozenset(self.responded),
            self.commit_index,
            self.last_applied,
            dict(self.next_index),
            dict(self.match_index),
        )


class RaftFactory(ProtocolFactory):
    name = "raft"

    def __init__(self, config: RaftConfig | None = None) -> None:
        self.config = config or RaftConfig()

    def boot(self, ctx: NodeContext, disk: DiskView) -> tuple[ProtocolNode, list[Effect]]:
        raw = disk.get(HARD_STATE_KEY)
        if raw is None:
            hard = HardState()
        elif isinstance(raw, HardState):
            hard = raw
        else:
            raise TypeError(f"corrupt hard state on {ctx.node_id}: {raw!r}")
        entries: list[LogEntry] = []
        for record in disk.log:
            if not isinstance(record, LogEntry):
                raise TypeError(f"corrupt log record on {ctx.node_id}: {record!r}")
            entries.append(record)
        node = RaftNode(self.config, ctx.node_id, ctx.peers, hard, RaftLog(entries))
        return node, [
            annotate("booted", term=hard.current_term, voted_for=hard.voted_for,
                     log_length=len(entries)),
            node.election_timer(ctx),
        ]
