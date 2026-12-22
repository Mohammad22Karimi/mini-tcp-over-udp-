"""Non-blocking live dashboard controller communicating over a subprocess stdin pipe (B4)."""

from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import threading
from typing import Any, Dict, Optional


class DashboardController:
    """Streams JSON-line metric snapshots to dashboard_viewer.py over stdin pipe.

    Uses a bounded queue (dropping the oldest item if full) and a background
    daemon thread so the caller (sender.py) never blocks on UI rendering.
    """

    def __init__(
        self,
        enabled: bool = False,
        queue_size: int = 32,
        viewer_path: Optional[str] = None,
    ) -> None:
        if queue_size < 1:
            raise ValueError(f"queue_size must be >= 1, got {queue_size}")

        self._queue_size: int = int(queue_size)
        self._viewer_path: str = viewer_path or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "dashboard_viewer.py"
        )
        self._lock = threading.Lock()
        self._enabled: bool = False
        self._proc: Optional[subprocess.Popen[str]] = None
        self._queue: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue(
            maxsize=self._queue_size
        )
        self._stop_event = threading.Event()
        self._writer_thread: Optional[threading.Thread] = None

        if enabled:
            self.enable()

    @property
    def enabled(self) -> bool:
        """Return True if the dashboard subprocess and writer thread are active."""
        with self._lock:
            return self._enabled

    def enable(self) -> None:
        """Start the viewer subprocess and background writer thread."""
        with self._lock:
            if self._enabled:
                return
            if not os.path.isfile(self._viewer_path):
                return

            try:
                self._proc = subprocess.Popen(
                    [sys.executable, self._viewer_path],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    text=True,
                    bufsize=1,
                )
            except OSError:
                self._proc = None
                self._enabled = False
                return

            self._stop_event.clear()
            self._queue = queue.Queue(maxsize=self._queue_size)
            self._enabled = True
            self._writer_thread = threading.Thread(
                target=self._writer_loop,
                name="DashboardWriter",
                daemon=True,
            )
            self._writer_thread.start()

    def disable(self) -> None:
        """Stop streaming metrics and tear down the viewer subprocess."""
        with self._lock:
            if not self._enabled and self._proc is None:
                return
            self._enabled = False
            self._stop_event.set()
            proc = self._proc
            self._proc = None
            thread = self._writer_thread
            self._writer_thread = None

        # Drain queue and push sentinel so writer wakes up immediately
        while True:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                break
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass

        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

        if proc is not None:
            try:
                if proc.stdin is not None and not proc.stdin.closed:
                    proc.stdin.close()
            except OSError:
                pass
            try:
                proc.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    proc.kill()

    def update(self, metrics: Dict[str, Any]) -> None:
        """Enqueue a metrics dict without blocking; drops oldest entry if queue is full."""
        if not self._enabled:
            return
        if self._stop_event.is_set():
            return

        snapshot = dict(metrics)
        try:
            self._queue.put_nowait(snapshot)
        except queue.Full:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(snapshot)
            except queue.Full:
                pass

    def close(self) -> None:
        """Flush queued updates briefly and cleanly shut down the viewer."""
        with self._lock:
            if not self._enabled and self._proc is None:
                return
            self._enabled = False
            proc = self._proc
            self._proc = None
            thread = self._writer_thread
            self._writer_thread = None

        self._stop_event.set()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                pass

        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

        if proc is not None:
            try:
                if proc.stdin is not None and not proc.stdin.closed:
                    proc.stdin.close()
            except OSError:
                pass
            try:
                proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    proc.kill()

    def _writer_loop(self) -> None:
        while True:
            try:
                item = self._queue.get(timeout=0.2)
            except queue.Empty:
                if self._stop_event.is_set():
                    break
                continue

            if item is None:
                break

            proc = self._proc
            if proc is None or proc.stdin is None or proc.poll() is not None:
                with self._lock:
                    self._enabled = False
                break

            try:
                line = json.dumps(item, default=str)
                proc.stdin.write(line + "\n")
                proc.stdin.flush()
            except (BrokenPipeError, OSError, ValueError):
                with self._lock:
                    self._enabled = False
                break

    def __enter__(self) -> "DashboardController":
        self.enable()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()
