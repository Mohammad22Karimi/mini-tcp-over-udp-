"""Live matplotlib dashboard viewer reading JSON lines from stdin (B4)."""

from __future__ import annotations

import json
import os
import queue
import sys
import threading
import time
from typing import Any, Dict, List


def _is_headless_environment() -> bool:
    if os.environ.get("MINI_TCP_HEADLESS") == "1":
        return True
    if sys.platform.startswith("linux"):
        if not os.environ.get("DISPLAY") and not os.environ.get("WAYLAND_DISPLAY"):
            return True
    return False


def _extract_point(
    msg: Dict[str, Any], start_time: float
) -> tuple[float, float, float, float]:
    t_val = msg.get("time", msg.get("t"))
    t = float(t_val) if t_val is not None else max(0.0, time.monotonic() - start_time)

    mss = float(msg.get("mss", 1000.0)) or 1000.0
    if "cwnd_mss" in msg:
        cwnd = float(msg["cwnd_mss"])
    elif "cwnd_bytes" in msg:
        cwnd = float(msg["cwnd_bytes"]) / mss
    elif "cwnd" in msg:
        val = float(msg["cwnd"])
        cwnd = val / mss if val > 200 else val
    else:
        cwnd = 1.0

    if "ssthresh_mss" in msg:
        sst = float(msg["ssthresh_mss"])
    elif "ssthresh_bytes" in msg:
        sst = float(msg["ssthresh_bytes"]) / mss
    elif "ssthresh" in msg:
        val = float(msg["ssthresh"])
        sst = val / mss if val > 200 else val
    else:
        sst = 16.0

    if "throughput_kibs" in msg:
        tp = float(msg["throughput_kibs"])
    elif "throughput_kbps" in msg:
        tp = float(msg["throughput_kbps"])
    elif "throughput" in msg:
        tp = float(msg["throughput"]) / 1024.0
    elif "goodput_kibs" in msg:
        tp = float(msg["goodput_kibs"])
    else:
        tp = 0.0

    return t, cwnd, sst, tp


def main() -> int:
    if _is_headless_environment():
        return 0

    try:
        import matplotlib.pyplot as plt
    except Exception:
        return 0

    try:
        plt.ion()
        fig, (ax_win, ax_tp) = plt.subplots(2, 1, figsize=(9, 6), sharex=True)
        fig.canvas.manager.set_window_title("mini-tcp Live Congestion Dashboard")

        (cwnd_line,) = ax_win.plot([], [], color="#1f77b4", lw=2.0, label="cwnd (MSS)")
        (sst_line,) = ax_win.step(
            [], [], where="post", color="#ff7f0e", ls="--", lw=1.6, label="ssthresh (MSS)"
        )
        ax_win.set_ylabel("Window (MSS)")
        ax_win.set_title("Congestion Window & Slow-Start Threshold")
        ax_win.grid(True, ls=":", alpha=0.55)
        ax_win.legend(loc="upper right", fontsize=8.5)

        (tp_line,) = ax_tp.plot([], [], color="#2ca02c", lw=2.0, label="Throughput (KiB/s)")
        ax_tp.set_xlabel("Time (s)")
        ax_tp.set_ylabel("Throughput (KiB/s)")
        ax_tp.set_title("Instantaneous / Cumulative Throughput")
        ax_tp.grid(True, ls=":", alpha=0.55)
        ax_tp.legend(loc="upper right", fontsize=8.5)

        fig.tight_layout()
        plt.show(block=False)
    except Exception:
        return 0

    msg_queue: queue.Queue[Dict[str, Any]] = queue.Queue(maxsize=256)
    eof_event = threading.Event()

    def _stdin_reader() -> None:
        try:
            for raw_line in sys.stdin:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    data = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(data, dict):
                    try:
                        msg_queue.put_nowait(data)
                    except queue.Full:
                        try:
                            msg_queue.get_nowait()
                        except queue.Empty:
                            pass
                        try:
                            msg_queue.put_nowait(data)
                        except queue.Full:
                            pass
        except Exception:
            pass
        finally:
            eof_event.set()

    reader = threading.Thread(target=_stdin_reader, name="StdinReader", daemon=True)
    reader.start()

    times: List[float] = []
    cwnds: List[float] = []
    ssts: List[float] = []
    tps: List[float] = []
    start_time = time.monotonic()

    try:
        while plt.fignum_exists(fig.number):
            updated = False
            latest_msg: Dict[str, Any] = {}
            while True:
                try:
                    msg = msg_queue.get_nowait()
                except queue.Empty:
                    break
                t, cwnd, sst, tp = _extract_point(msg, start_time)
                times.append(t)
                cwnds.append(cwnd)
                ssts.append(sst)
                tps.append(tp)
                latest_msg = msg
                updated = True

            if updated and times:
                cwnd_line.set_data(times, cwnds)
                sst_line.set_data(times, ssts)
                tp_line.set_data(times, tps)

                for ax in (ax_win, ax_tp):
                    ax.relim()
                    ax.autoscale_view()
                    ax.set_ylim(bottom=0)

                status_parts = []
                if "state" in latest_msg:
                    status_parts.append(f"state={latest_msg['state']}")
                if "rwnd_bytes" in latest_msg:
                    status_parts.append(f"rwnd={latest_msg['rwnd_bytes']}B")
                if "rtt_ms" in latest_msg:
                    status_parts.append(f"RTT={float(latest_msg['rtt_ms']):.1f}ms")
                if status_parts:
                    fig.suptitle(" | ".join(status_parts), fontsize=9.5)

                fig.canvas.draw_idle()

            plt.pause(0.05)

            if eof_event.is_set() and msg_queue.empty():
                break
    except Exception:
        return 0
    finally:
        try:
            plt.close(fig)
        except Exception:
            pass

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
