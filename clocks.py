"""
Core logical clock implementations: Lamport Timestamps and Vector Clocks.
Uses only Python 3 standard library.
"""

from __future__ import annotations

from typing import List, Sequence


class LamportClock:
    """Scalar logical clock following Lamport's (1978) rules."""

    def __init__(self, initial: int = 0) -> None:
        if initial < 0:
            raise ValueError("Initial Lamport timestamp must be non-negative.")
        self._time: int = initial

    @property
    def time(self) -> int:
        """Return the current Lamport timestamp."""
        return self._time

    def tick(self) -> int:
        """Rule 1 (Internal event): L_i <- L_i + 1."""
        self._time += 1
        return self._time

    def on_send(self) -> int:
        """Rule 2 (Send event): L_i <- L_i + 1, return timestamp to attach."""
        self._time += 1
        return self._time

    def on_receive(self, received_timestamp: int) -> int:
        """Rule 3 (Receive event): L_j <- max(L_j, t) + 1."""
        if received_timestamp < 0:
            raise ValueError("Received timestamp must be non-negative.")
        self._time = max(self._time, received_timestamp) + 1
        return self._time

    def __repr__(self) -> str:
        return f"LamportClock(time={self._time})"


class VectorClock:
    """Vector logical clock following Fidge (1988) / Mattern (1989) rules."""

    def __init__(self, num_processes: int, process_index: int) -> None:
        if num_processes <= 0:
            raise ValueError("num_processes must be positive.")
        if not (0 <= process_index < num_processes):
            raise ValueError("process_index out of range.")
        self._num_processes: int = num_processes
        self._index: int = process_index
        self._vector: List[int] = [0] * num_processes

    @property
    def vector(self) -> List[int]:
        """Return a defensive copy of the current vector clock."""
        return list(self._vector)

    def tick(self) -> List[int]:
        """Internal event: V_i[i] <- V_i[i] + 1."""
        self._vector[self._index] += 1
        return self.vector

    def on_send(self) -> List[int]:
        """Send event: V_i[i] <- V_i[i] + 1, return vector snapshot to attach."""
        self._vector[self._index] += 1
        return self.vector

    def on_receive(self, received_vector: Sequence[int]) -> List[int]:
        """
        Receive event:
        1. V_j[k] <- max(V_j[k], V_msg[k]) for all k
        2. V_j[j] <- V_j[j] + 1
        """
        if len(received_vector) != self._num_processes:
            raise ValueError(
                f"Vector length mismatch: expected {self._num_processes}, "
                f"got {len(received_vector)}."
            )
        for k in range(self._num_processes):
            if received_vector[k] < 0:
                raise ValueError("Vector clock entries must be non-negative.")
            if received_vector[k] > self._vector[k]:
                self._vector[k] = received_vector[k]
        self._vector[self._index] += 1
        return self.vector

    @staticmethod
    def compare(v1: Sequence[int], v2: Sequence[int]) -> str:
        """
        Compare two vector timestamps v1 and v2.

        Returns:
            'EQUAL'      if v1 == v2
            'BEFORE'     if v1 < v2  (a -> b, happens-before)
            'AFTER'      if v1 > v2  (b -> a)
            'CONCURRENT' if neither v1 <= v2 nor v2 <= v1 (a || b)
        """
        if len(v1) != len(v2):
            raise ValueError("Cannot compare vectors of different lengths.")

        less_or_equal = all(a <= b for a, b in zip(v1, v2))
        greater_or_equal = all(a >= b for a, b in zip(v1, v2))

        if less_or_equal and greater_or_equal:
            return "EQUAL"
        if less_or_equal:
            return "BEFORE"
        if greater_or_equal:
            return "AFTER"
        return "CONCURRENT"

    def __repr__(self) -> str:
        return f"VectorClock(index={self._index}, vector={self._vector})"
