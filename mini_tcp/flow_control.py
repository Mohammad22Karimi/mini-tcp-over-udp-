"""Flow-control bounded receive buffer for receiver-side rwnd backpressure (B1)."""

from __future__ import annotations

import threading
from typing import Callable, Optional


class ReceiveBuffer:
    """Thread-safe bounded receive buffer with optional paced background reader.

    When ``read_delay_ms > 0`` and ``capacity`` is small (e.g. 4096 or 8192),
    incoming data fills the buffer so ``advertised_window()`` drops toward 0,
    and the reader thread drains ``read_chunk_bytes`` every ``read_delay_ms`` ms
    to re-open the advertised window.
    """

    def __init__(
        self,
        capacity: int = 64000,
        read_delay_ms: float = 0.0,
        read_chunk_bytes: int = 4096,
        write_callback: Optional[Callable[[bytes], None]] = None,
    ) -> None:
        if capacity <= 0:
            raise ValueError(f"capacity must be positive, got {capacity}")
        if read_delay_ms < 0:
            raise ValueError(f"read_delay_ms must be >= 0, got {read_delay_ms}")
        if read_chunk_bytes <= 0:
            raise ValueError(
                f"read_chunk_bytes must be positive, got {read_chunk_bytes}"
            )

        self.capacity: int = int(capacity)
        self.read_delay_ms: float = float(read_delay_ms)
        self.read_chunk_bytes: int = int(read_chunk_bytes)
        self.write_callback: Optional[Callable[[bytes], None]] = write_callback

        self._buf = bytearray()
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._stop_event = threading.Event()
        self._stopped = False
        self._reader_thread: Optional[threading.Thread] = None

    @property
    def buffered_bytes(self) -> int:
        """Current number of unread bytes held in the receive buffer."""
        with self._lock:
            return len(self._buf)

    def advertised_window(self) -> int:
        """Return available free buffer space in bytes (rwnd)."""
        with self._lock:
            return max(0, self.capacity - len(self._buf))

    def can_accept(self, nbytes: int) -> bool:
        """Return True if ``nbytes`` fits in the remaining buffer capacity."""
        if nbytes < 0:
            return False
        with self._lock:
            return nbytes <= max(0, self.capacity - len(self._buf))

    def write(self, data: bytes) -> bool:
        """Append ``data`` to the buffer if enough free space exists.

        Returns True if accepted, False if the buffer would overflow.
        """
        if not data:
            return True
        with self._cond:
            available = self.capacity - len(self._buf)
            if len(data) > available:
                return False
            self._buf.extend(data)
            self._cond.notify_all()
            return True

    def read(self, nbytes: Optional[int] = None) -> bytes:
        """Synchronously pop up to ``nbytes`` (or ``read_chunk_bytes``) from the buffer."""
        limit = self.read_chunk_bytes if nbytes is None else int(nbytes)
        if limit <= 0:
            return b""
        with self._cond:
            if not self._buf:
                return b""
            take = min(limit, len(self._buf))
            chunk = bytes(self._buf[:take])
            del self._buf[:take]
            self._cond.notify_all()
            return chunk

    def start_reader(self) -> None:
        """Start the background reader daemon thread if not already running."""
        with self._lock:
            if self._reader_thread is not None and self._reader_thread.is_alive():
                return
            self._stopped = False
            self._stop_event.clear()
            self._reader_thread = threading.Thread(
                target=self._reader_loop,
                name="ReceiveBufferReader",
                daemon=True,
            )
            self._reader_thread.start()

    def _pop_chunk(self) -> bytes:
        with self._cond:
            if not self._buf:
                return b""
            take = min(self.read_chunk_bytes, len(self._buf))
            chunk = bytes(self._buf[:take])
            del self._buf[:take]
            self._cond.notify_all()
            return chunk

    def _reader_loop(self) -> None:
        delay_s = self.read_delay_ms / 1000.0
        while True:
            with self._cond:
                while not self._buf and not self._stopped:
                    self._cond.wait()
                if self._stopped:
                    break
                if delay_s <= 0.0:
                    take = min(self.read_chunk_bytes, len(self._buf))
                    chunk = bytes(self._buf[:take])
                    del self._buf[:take]
                    self._cond.notify_all()
                else:
                    chunk = b""

            if delay_s > 0.0:
                if self._stop_event.wait(timeout=delay_s):
                    break
                chunk = self._pop_chunk()

            if chunk and self.write_callback is not None:
                self.write_callback(chunk)

    def stop_and_flush(self) -> bytes:
        """Stop the background reader thread and flush all remaining buffered bytes.

        If ``write_callback`` is configured, remaining bytes are delivered to it
        in ``read_chunk_bytes`` chunks. Also returns the flushed bytes.
        """
        with self._cond:
            self._stopped = True
            self._stop_event.set()
            self._cond.notify_all()
            thread = self._reader_thread
            self._reader_thread = None

        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)

        with self._cond:
            remaining = bytes(self._buf)
            self._buf.clear()
            self._cond.notify_all()

        if remaining and self.write_callback is not None:
            for offset in range(0, len(remaining), self.read_chunk_bytes):
                self.write_callback(remaining[offset : offset + self.read_chunk_bytes])

        return remaining
