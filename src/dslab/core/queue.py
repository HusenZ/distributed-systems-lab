"""Binary-heap event queue with O(1) lazy cancellation and periodic compaction."""

from __future__ import annotations

import heapq

from dslab.core.events import EventState, ScheduledEvent

type _Entry = tuple[int, int, int, ScheduledEvent]


class EventQueue:
    """Min-heap of scheduled events keyed by ``(time, tiebreak, seq)``.

    Cancelling only flags the event; popped cancelled entries are skipped. When cancelled
    entries exceed half the heap (and a minimum size), the heap is rebuilt. The rebuild
    cannot change pop order because the key is a total order.
    """

    __slots__ = ("_cancelled", "_heap")

    COMPACT_MIN = 1024

    def __init__(self) -> None:
        self._heap: list[_Entry] = []
        self._cancelled = 0

    def push(self, ev: ScheduledEvent) -> None:
        if ev.state is not EventState.PENDING:
            raise ValueError("only pending events can be queued")
        heapq.heappush(self._heap, (ev.time, ev.tiebreak, ev.seq, ev))

    def pop(self) -> ScheduledEvent | None:
        heap = self._heap
        while heap:
            ev = heapq.heappop(heap)[3]
            if ev.state is EventState.CANCELLED:
                self._cancelled -= 1
                continue
            ev.state = EventState.FIRED
            return ev
        return None

    def peek_time(self) -> int | None:
        heap = self._heap
        while heap and heap[0][3].state is EventState.CANCELLED:
            heapq.heappop(heap)
            self._cancelled -= 1
        return heap[0][0] if heap else None

    def cancel(self, ev: ScheduledEvent) -> bool:
        """Cancel a pending event. Returns False if it already fired or was cancelled."""
        if ev.state is not EventState.PENDING:
            return False
        ev.state = EventState.CANCELLED
        self._cancelled += 1
        if self._cancelled > self.COMPACT_MIN and 2 * self._cancelled > len(self._heap):
            self._compact()
        return True

    def _compact(self) -> None:
        self._heap = [e for e in self._heap if e[3].state is not EventState.CANCELLED]
        heapq.heapify(self._heap)
        self._cancelled = 0

    def __len__(self) -> int:
        return len(self._heap) - self._cancelled

    @property
    def physical_size(self) -> int:
        """Heap entries including not-yet-discarded cancelled ones (for diagnostics)."""
        return len(self._heap)

    def pending(self) -> list[ScheduledEvent]:
        """Live events in dispatch order. O(n log n); for snapshots and state hashing only."""
        live = [e for e in self._heap if e[3].state is EventState.PENDING]
        live.sort(key=lambda e: (e[0], e[1], e[2]))
        return [e[3] for e in live]
