"""Congestion control state machine supporting TCP Reno and TCP Tahoe."""

from __future__ import annotations

import time
from typing import Dict, List, Optional


class CongestionControl:
    """TCP Congestion Control (Reno and Tahoe) tracking cwnd and ssthresh in bytes.

    States:
        - "SLOW_START"
        - "CONGESTION_AVOIDANCE"
        - "FAST_RECOVERY"
    """

    SLOW_START = "SLOW_START"
    CONGESTION_AVOIDANCE = "CONGESTION_AVOIDANCE"
    FAST_RECOVERY = "FAST_RECOVERY"

    def __init__(
        self,
        algorithm: str = "reno",
        mss: int = 1000,
        initial_cwnd_mss: int = 1,
        initial_ssthresh_mss: int = 16,
    ) -> None:
        algo = algorithm.lower().strip()
        if algo not in ("reno", "tahoe"):
            raise ValueError(f"Unsupported congestion control algorithm: {algorithm!r}")
        if mss <= 0:
            raise ValueError(f"mss must be positive, got {mss}")
        if initial_cwnd_mss < 1:
            raise ValueError(f"initial_cwnd_mss must be >= 1, got {initial_cwnd_mss}")
        if initial_ssthresh_mss < 1:
            raise ValueError(
                f"initial_ssthresh_mss must be >= 1, got {initial_ssthresh_mss}"
            )

        self.algorithm: str = algo
        self.mss: int = int(mss)
        self.cwnd: float = float(initial_cwnd_mss * self.mss)
        self.ssthresh: float = float(initial_ssthresh_mss * self.mss)
        self.state: str = (
            self.CONGESTION_AVOIDANCE
            if self.cwnd >= self.ssthresh
            else self.SLOW_START
        )
        self._start_time: float = time.monotonic()
        self.history: List[Dict[str, object]] = []
        self._record(t=0.0, event="init")

    @property
    def cwnd_mss(self) -> float:
        """Current congestion window expressed in MSS units."""
        return self.cwnd / self.mss

    @property
    def ssthresh_mss(self) -> float:
        """Current slow-start threshold expressed in MSS units."""
        return self.ssthresh / self.mss

    def _timestamp(self, t: Optional[float]) -> float:
        if t is not None:
            return float(t)
        return max(0.0, time.monotonic() - self._start_time)

    def _record(self, t: Optional[float], event: str) -> None:
        self.history.append(
            {
                "time": self._timestamp(t),
                "cwnd_bytes": float(self.cwnd),
                "cwnd_mss": float(self.cwnd / self.mss),
                "ssthresh_bytes": float(self.ssthresh),
                "ssthresh_mss": float(self.ssthresh / self.mss),
                "state": self.state,
                "event": event,
            }
        )

    def on_new_ack(self, t: Optional[float] = None) -> None:
        """Handle arrival of an ACK acknowledging new data."""
        if self.state == self.FAST_RECOVERY:
            self.cwnd = float(self.ssthresh)
            self.state = self.CONGESTION_AVOIDANCE
            self._record(t, "fast_recovery_exit")
            return

        if self.state == self.SLOW_START:
            self.cwnd += float(self.mss)
            if self.cwnd >= self.ssthresh:
                self.state = self.CONGESTION_AVOIDANCE
            self._record(t, "new_ack_ss")
            return

        # CONGESTION_AVOIDANCE: additive increase (~1 MSS per RTT)
        self.cwnd += (self.mss * self.mss) / self.cwnd
        self._record(t, "new_ack_ca")

    def on_dup_ack(self, dup_count: int, t: Optional[float] = None) -> None:
        """Handle arrival of a duplicate ACK."""
        if dup_count < 3:
            return

        if dup_count == 3 and self.state != self.FAST_RECOVERY:
            self.ssthresh = float(max(int(self.cwnd // 2), self.mss))
            if self.algorithm == "reno":
                self.cwnd = float(self.ssthresh + 3 * self.mss)
                self.state = self.FAST_RECOVERY
            else:
                self.cwnd = float(self.mss)
                self.state = self.SLOW_START
            self._record(t, "fast_retransmit")
        elif self.algorithm == "reno" and self.state == self.FAST_RECOVERY:
            self.cwnd += float(self.mss)
            self._record(t, "dup_ack_fr")

    def on_timeout(self, t: Optional[float] = None) -> None:
        """Handle retransmission timeout (RTO expiration)."""
        self.ssthresh = float(max(int(self.cwnd // 2), self.mss))
        self.cwnd = float(self.mss)
        self.state = self.SLOW_START
        self._record(t, "timeout")

    def window_packets(self, rwnd_bytes: Optional[int] = None) -> int:
        """Return effective send window in whole MSS packets."""
        if rwnd_bytes is not None:
            if rwnd_bytes <= 0:
                return 0
            effective_bytes = min(self.cwnd, float(rwnd_bytes))
            return max(0, int(effective_bytes // self.mss))
        return max(1, int(self.cwnd // self.mss))
