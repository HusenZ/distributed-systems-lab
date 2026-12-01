"""Raft consensus (Ongaro & Ousterhout, extended paper, Figure 2).

Current scope: leader election, heartbeats, terms and step-down (roadmap phase 4).
Log replication, commitment and the state machine arrive in phase 5; the log data
structure is already here because RequestVote's up-to-date check depends on it.
"""

from dslab.protocols.raft.config import KNOWN_BUGS, RaftConfig
from dslab.protocols.raft.node import RaftFactory, RaftNode
from dslab.protocols.raft.state import HardState, LogEntry, Role

__all__ = ["KNOWN_BUGS", "HardState", "LogEntry", "RaftConfig", "RaftFactory", "RaftNode", "Role"]
