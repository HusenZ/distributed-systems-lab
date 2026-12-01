from __future__ import annotations

from dataclasses import dataclass

from dslab.core.types import NodeId
from dslab.protocols.raft.state import LogEntry


@dataclass(frozen=True, slots=True)
class RequestVote:
    term: int
    candidate_id: NodeId
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True, slots=True)
class RequestVoteResponse:
    term: int
    vote_granted: bool


@dataclass(frozen=True, slots=True)
class AppendEntries:
    term: int
    leader_id: NodeId
    prev_log_index: int
    prev_log_term: int
    entries: tuple[LogEntry, ...]
    leader_commit: int


@dataclass(frozen=True, slots=True)
class AppendEntriesResponse:
    """``match_index`` is not in the paper's minimal RPC and is not optional here.

    On a network that reorders and duplicates, the leader cannot infer from its *current*
    next_index which request a success answers. The follower reports what it now holds:
    ``prev_log_index + len(entries)``.
    """

    term: int
    success: bool
    match_index: int


type RaftMessage = RequestVote | RequestVoteResponse | AppendEntries | AppendEntriesResponse
