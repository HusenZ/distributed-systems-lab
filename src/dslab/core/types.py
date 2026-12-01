"""Primitive identifiers and time aliases shared by every layer.

Virtual time is an integer number of microseconds. Floats are never used for time:
float accumulation makes equality fragile and ordering platform-sensitive.
"""

type VTime = int
"""A point in virtual time, in integer microseconds since the start of the run."""

type Duration = int
"""A span of virtual (or node-local) time, in integer microseconds."""

type NodeId = str
"""Stable node identifier such as ``"n1"``. Collections are always iterated in sorted order."""

type MessageId = int
type StepIndex = int
