"""Dynamic RTT / RTO estimator implementing RFC 6298 and Karn's algorithm."""

from __future__ import annotations

from typing import Optional

from mini_tcp.protocol import INITIAL_RTO, MAX_RTO, MIN_RTO


class RTTEstimator:
    """Estimates smoothed RTT, RTT variance, and RTO using Karn's algorithm."""

    def __init__(
        self,
        initial_rto: float = INITIAL_RTO,
        min_rto: float = MIN_RTO,
        max_rto: float = MAX_RTO,
    ) -> None:
        self.initial_rto = float(initial_rto)
        self.min_rto = float(min_rto)
        self.max_rto = float(max_rto)

        self.est_rtt: Optional[float] = None
        self.dev_rtt: Optional[float] = None
        self.rto: float = self.initial_rto
        self.sample_count: int = 0

    @property
    def est_rtt_ms(self) -> Optional[float]:
        return None if self.est_rtt is None else self.est_rtt * 1000.0

    @property
    def rto_ms(self) -> float:
        return self.rto * 1000.0

    def update(self, sample_rtt: float, retransmitted: bool = False) -> float:
        """Update EstRTT, DevRTT, and RTO from a SampleRTT (in seconds).

        Implements Karn's algorithm: samples from retransmitted packets are ignored.
        """
        if retransmitted:
            return self.rto

        sample = float(sample_rtt)
        if sample < 0.0:
            return self.rto

        if self.est_rtt is None or self.dev_rtt is None:
            self.est_rtt = sample
            self.dev_rtt = sample / 2.0
        else:
            est_old = self.est_rtt
            self.est_rtt = 0.875 * est_old + 0.125 * sample
            self.dev_rtt = 0.75 * self.dev_rtt + 0.25 * abs(sample - est_old)

        self.sample_count += 1
        computed = self.est_rtt + 4.0 * self.dev_rtt
        self.rto = max(self.min_rto, min(self.max_rto, computed))
        return self.rto

    def backoff(self, factor: float = 2.0) -> float:
        """Apply exponential RTO backoff on timeout, capped at ``max_rto``."""
        self.rto = max(self.min_rto, min(self.max_rto, self.rto * float(factor)))
        return self.rto

    def current_rto(self) -> float:
        return self.rto

    def reset(self) -> None:
        self.est_rtt = None
        self.dev_rtt = None
        self.rto = self.initial_rto
        self.sample_count = 0
