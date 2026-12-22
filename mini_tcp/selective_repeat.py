"""Selective Repeat out-of-order receive buffer (B2)."""

from __future__ import annotations

import threading
from typing import Dict, List, Tuple


class ReorderBuffer:
    """Out-of-order packet reorder buffer for Selective Repeat receiver mode."""

    def __init__(self, max_window_chunks: int = 64, initial_seq: int = 0) -> None:
        if max_window_chunks <= 0:
            raise ValueError(
                f"max_window_chunks must be positive, got {max_window_chunks}"
            )
        self.max_window_chunks: int = int(max_window_chunks)
        self.expected_seq: int = int(initial_seq)
        self._buffer: Dict[int, bytes] = {}
        self._lock = threading.Lock()

    @property
    def buffered_count(self) -> int:
        """Number of out-of-order chunks currently buffered."""
        with self._lock:
            return len(self._buffer)

    def buffered_seqs(self) -> List[int]:
        """Sorted list of sequence numbers currently buffered out of order."""
        with self._lock:
            return sorted(self._buffer.keys())

    def insert(self, rel_seq: int, payload: bytes) -> Tuple[bool, List[Tuple[int, bytes]]]:
        """Insert a received chunk by relative sequence number.

        Returns ``(accepted, delivered)``:
            - ``rel_seq < expected_seq``: duplicate already delivered -> ``(False, [])``
              (caller should still send an ACK for ``rel_seq``).
            - ``rel_seq >= expected_seq + max_window_chunks``: outside receive
              window -> ``(False, [])``.
            - Already buffered duplicate -> ``(False, [])``.
            - Newly buffered chunk in window -> ``(True, delivered)`` where
              ``delivered`` is the contiguous list of ``(seq, payload)`` pairs
              starting at ``expected_seq``, advancing ``expected_seq`` accordingly.
        """
        with self._lock:
            if rel_seq < self.expected_seq:
                return False, []
            if rel_seq >= self.expected_seq + self.max_window_chunks:
                return False, []
            if rel_seq in self._buffer:
                return False, []

            self._buffer[rel_seq] = payload

            delivered: List[Tuple[int, bytes]] = []
            while self.expected_seq in self._buffer:
                chunk = self._buffer.pop(self.expected_seq)
                delivered.append((self.expected_seq, chunk))
                self.expected_seq += 1

            return True, delivered
