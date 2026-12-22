"""Unreliable UDP channel simulator with non-blocking heapq scheduler."""

from __future__ import annotations

import heapq
import random
import socket
import threading
import time
from typing import Any, Callable, Optional

from mini_tcp.protocol import FLAG_DATA


class UnreliableChannel:
    """Simulates packet loss, 1-bit corruption, one-way delay, and bounded reordering over UDP."""

    def __init__(
        self,
        sock: socket.socket,
        loss: float = 0.0,
        corrupt: float = 0.0,
        delay_ms: float = 0.0,
        reorder: float = 0.0,
        seed: Optional[int] = None,
        fault_schedule: Optional[Any] = None,
        raw_mode: bool = False,
        log_fn: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.sock = sock
        self.loss = max(0.0, min(1.0, float(loss)))
        self.corrupt = max(0.0, min(1.0, float(corrupt)))
        self.delay_ms = max(0.0, float(delay_ms))
        self.reorder = max(0.0, min(1.0, float(reorder)))
        self.rng = random.Random(seed)
        self.fault_schedule = fault_schedule
        self.raw_mode = bool(raw_mode)
        self.log_fn = log_fn

        self.sent_count = 0
        self.dropped_count = 0
        self.corrupted_count = 0
        self.reordered_count = 0

        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._heap: list[tuple[float, int, bytes, tuple[str, int]]] = []
        self._seq_order = 0
        # (held_deadline, raw_bytes, addr, rel_seq)
        self._held_reorder: Optional[tuple[float, bytes, tuple[str, int], Optional[int]]] = None
        self._pending_sends = 0
        self._closed = False

        self._worker = threading.Thread(
            target=self._run_loop,
            name="UnreliableChannelWorker",
            daemon=True,
        )
        self._worker.start()

    def _emit_log(self, msg: str) -> None:
        if self.log_fn is not None:
            try:
                self.log_fn(msg)
            except Exception:
                pass

    def _flip_random_bit(self, raw_bytes: bytes) -> bytes:
        if not raw_bytes:
            return raw_bytes
        buf = bytearray(raw_bytes)
        byte_idx = self.rng.randrange(len(buf))
        bit_idx = self.rng.randrange(8)
        buf[byte_idx] ^= 1 << bit_idx
        return bytes(buf)

    def _check_fault_schedule(self, flags: int, rel_seq: Optional[int], attempt: int) -> Optional[str]:
        sched = self.fault_schedule
        if sched is None or rel_seq is None:
            return None

        if callable(sched):
            action = sched(rel_seq, attempt, flags)
            if action is None:
                return None
            action_str = str(action).lower()
            return "drop" if action_str == "loss" else action_str

        if isinstance(sched, dict):
            if (rel_seq, attempt) in sched:
                val = str(sched[(rel_seq, attempt)]).lower()
                return "drop" if val == "loss" else val
            for key, action_name in (
                ("drop", "drop"),
                ("loss", "drop"),
                ("corrupt", "corrupt"),
                ("reorder", "reorder"),
            ):
                targets = sched.get(key)
                if targets is not None:
                    if (rel_seq, attempt) in targets or (attempt == 1 and rel_seq in targets):
                        return action_name
            if attempt == 1 and rel_seq in sched and isinstance(sched[rel_seq], str):
                val = sched[rel_seq].lower()
                return "drop" if val == "loss" else val
            return None

        if isinstance(sched, (set, frozenset, list, tuple)):
            if (rel_seq, attempt) in sched or (attempt == 1 and rel_seq in sched):
                return "drop"
            return None

        return None

    def send_packet(
        self,
        raw_bytes: bytes,
        addr: tuple[str, int],
        flags: int = 0,
        rel_seq: Optional[int] = None,
        attempt: int = 1,
    ) -> bool:
        """Queue or transmit a packet non-blockingly through the simulated channel.

        Returns True if the packet was scheduled/sent, or False if dropped.
        """
        is_data = bool(flags & FLAG_DATA)
        do_reorder = False
        logs_to_emit: list[str] = []
        seq_label = f"#{rel_seq}" if rel_seq is not None else "#?"

        if is_data:
            scheduled = self._check_fault_schedule(flags, rel_seq, attempt)
            if scheduled == "drop":
                with self._lock:
                    self.dropped_count += 1
                suffix = " (raw UDP: no retransmission)" if self.raw_mode else ""
                self._emit_log(f"[LOSS] Seq {seq_label} dropped by channel{suffix}")
                return False
            elif scheduled == "corrupt":
                raw_bytes = self._flip_random_bit(raw_bytes)
                with self._lock:
                    self.corrupted_count += 1
                logs_to_emit.append(f"[CORRUPT] Seq {seq_label} bit flipped by channel")
            elif scheduled == "reorder":
                do_reorder = True
            else:
                if self.loss > 0.0 and self.rng.random() < self.loss:
                    with self._lock:
                        self.dropped_count += 1
                    suffix = " (raw UDP: no retransmission)" if self.raw_mode else ""
                    self._emit_log(f"[LOSS] Seq {seq_label} dropped by channel{suffix}")
                    return False

                if self.corrupt > 0.0 and self.rng.random() < self.corrupt:
                    raw_bytes = self._flip_random_bit(raw_bytes)
                    with self._lock:
                        self.corrupted_count += 1
                    logs_to_emit.append(f"[CORRUPT] Seq {seq_label} bit flipped by channel")

                if self.reorder > 0.0 and self.rng.random() < self.reorder:
                    do_reorder = True

        now = time.monotonic()
        deliver_at = now + (self.delay_ms / 1000.0)
        send_directly = False

        with self._cond:
            if self._closed:
                return False

            if is_data and do_reorder and self._held_reorder is None:
                hold_ms = max(12.0, min(self.delay_ms + 10.0, 35.0))
                held_deadline = deliver_at + (hold_ms / 1000.0)
                self._held_reorder = (held_deadline, raw_bytes, addr, rel_seq)
                self.reordered_count += 1
                self._pending_sends += 1
                self._cond.notify_all()
            else:
                if is_data and self._held_reorder is not None:
                    held_deadline, held_raw, held_addr, held_seq = self._held_reorder
                    self._held_reorder = None
                    held_label = f"#{held_seq}" if held_seq is not None else "#?"
                    logs_to_emit.append(f"[REORDER] Seq {held_label} delayed behind Seq {seq_label}")

                    self._seq_order += 1
                    cur_order = self._seq_order
                    self._seq_order += 1
                    held_order = self._seq_order
                    held_deliver_at = min(held_deadline, deliver_at + 0.002)

                    if self.delay_ms <= 0.0 and not self._heap:
                        # Send current packet immediately, schedule held packet behind it
                        self._pending_sends += 1
                        send_directly = True
                        heapq.heappush(self._heap, (held_deliver_at, held_order, held_raw, held_addr))
                    else:
                        self._pending_sends += 1
                        heapq.heappush(self._heap, (deliver_at, cur_order, raw_bytes, addr))
                        heapq.heappush(self._heap, (held_deliver_at, held_order, held_raw, held_addr))
                    self._cond.notify_all()
                elif self.delay_ms <= 0.0 and not self._heap:
                    self._pending_sends += 1
                    send_directly = True
                else:
                    self._seq_order += 1
                    self._pending_sends += 1
                    heapq.heappush(self._heap, (deliver_at, self._seq_order, raw_bytes, addr))
                    self._cond.notify_all()

        for msg in logs_to_emit:
            self._emit_log(msg)

        if send_directly:
            try:
                self.sock.sendto(raw_bytes, addr)
                with self._cond:
                    self.sent_count += 1
            except OSError:
                pass
            finally:
                with self._cond:
                    self._pending_sends -= 1
                    if self._pending_sends == 0:
                        self._cond.notify_all()

        return True

    def _run_loop(self) -> None:
        while True:
            batch: list[tuple[bytes, tuple[str, int], Optional[int], bool]] = []
            with self._cond:
                while True:
                    if self._closed and not self._heap and self._held_reorder is None:
                        return

                    now = time.monotonic()
                    if self._held_reorder is not None:
                        held_deadline, held_raw, held_addr, held_seq = self._held_reorder
                        if now >= held_deadline:
                            self._held_reorder = None
                            batch.append((held_raw, held_addr, held_seq, True))
                            break

                    if self._heap and self._heap[0][0] <= now:
                        _, _, raw, addr = heapq.heappop(self._heap)
                        batch.append((raw, addr, None, False))
                        break

                    next_times: list[float] = []
                    if self._heap:
                        next_times.append(self._heap[0][0])
                    if self._held_reorder is not None:
                        next_times.append(self._held_reorder[0])

                    if not next_times:
                        self._cond.wait()
                    else:
                        wait_s = max(0.0, min(next_times) - now)
                        self._cond.wait(timeout=wait_s)

            for raw, addr, held_seq, was_held_timeout in batch:
                if was_held_timeout:
                    seq_label = f"#{held_seq}" if held_seq is not None else "#?"
                    self._emit_log(f"[REORDER] Seq {seq_label} delayed (released after hold)")
                try:
                    self.sock.sendto(raw, addr)
                    with self._cond:
                        self.sent_count += 1
                except OSError:
                    pass
                finally:
                    with self._cond:
                        self._pending_sends -= 1
                        if self._pending_sends == 0:
                            self._cond.notify_all()

    def flush(self, timeout: float = 2.0) -> bool:
        """Wait until all queued/held packets are transmitted or ``timeout`` expires."""
        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._cond:
            while self._heap or self._held_reorder is not None or self._pending_sends > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    return False
                self._cond.wait(timeout=remaining)
            return True

    def close(self) -> None:
        """Stop the background worker thread and discard any un-sent queued packets."""
        with self._cond:
            if self._closed:
                return
            self._closed = True
            dropped_pending = len(self._heap) + (1 if self._held_reorder is not None else 0)
            self._heap.clear()
            self._held_reorder = None
            self._pending_sends = max(0, self._pending_sends - dropped_pending)
            self._cond.notify_all()

        if threading.current_thread() is not self._worker:
            self._worker.join(timeout=0.5)
