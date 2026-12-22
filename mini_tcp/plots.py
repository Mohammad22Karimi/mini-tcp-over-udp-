"""Matplotlib visualization helpers for congestion control and Tahoe vs Reno analysis."""

from __future__ import annotations

import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

import matplotlib

matplotlib.use("Agg")
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
from matplotlib.gridspec import GridSpec


def _ensure_parent_dir(output_path: str) -> None:
    parent = os.path.dirname(os.path.abspath(output_path))
    if parent:
        os.makedirs(parent, exist_ok=True)


def _extract_series(
    history: Sequence[Dict[str, Any]],
) -> Tuple[List[float], List[float], List[float], List[str], List[str]]:
    times: List[float] = []
    cwnd_mss: List[float] = []
    ssthresh_mss: List[float] = []
    states: List[str] = []
    events: List[str] = []

    for idx, entry in enumerate(history):
        t = float(entry.get("time", float(idx)))
        if "cwnd_mss" in entry:
            cwnd = float(entry["cwnd_mss"])
        else:
            cwnd = float(entry.get("cwnd_bytes", 1000.0)) / 1000.0

        if "ssthresh_mss" in entry:
            sst = float(entry["ssthresh_mss"])
        else:
            sst = float(entry.get("ssthresh_bytes", 16000.0)) / 1000.0

        times.append(t)
        cwnd_mss.append(cwnd)
        ssthresh_mss.append(sst)
        states.append(str(entry.get("state", "SLOW_START")))
        events.append(str(entry.get("event", "")))

    return times, cwnd_mss, ssthresh_mss, states, events


def _shade_states(
    ax: plt.Axes, times: Sequence[float], states: Sequence[str]
) -> None:
    if len(times) < 2:
        return

    state_colors = {
        "SLOW_START": ("#d4edda", 0.35),
        "CONGESTION_AVOIDANCE": ("#d1ecf1", 0.30),
        "FAST_RECOVERY": ("#fff3cd", 0.45),
    }

    start_idx = 0
    for i in range(1, len(times)):
        if states[i] != states[start_idx] or i == len(times) - 1:
            end_idx = i if states[i] != states[start_idx] else i
            color, alpha = state_colors.get(states[start_idx], ("#eeeeee", 0.2))
            if times[end_idx] > times[start_idx]:
                ax.axvspan(
                    times[start_idx],
                    times[end_idx],
                    color=color,
                    alpha=alpha,
                    zorder=0,
                )
            start_idx = i


def _annotate_events(
    ax: plt.Axes,
    times: Sequence[float],
    cwnd_mss: Sequence[float],
    events: Sequence[str],
    max_annotations: int = 6,
) -> None:
    fast_rtx_pts = [
        (times[i], cwnd_mss[i])
        for i, ev in enumerate(events)
        if ev == "fast_retransmit"
    ]
    timeout_pts = [
        (times[i], cwnd_mss[i])
        for i, ev in enumerate(events)
        if ev == "timeout"
    ]

    if fast_rtx_pts:
        fx, fy = zip(*fast_rtx_pts)
        ax.scatter(
            fx,
            fy,
            marker="^",
            s=75,
            color="#9467bd",
            edgecolor="#3d1f5c",
            zorder=5,
            label=f"Fast Retransmit (3 Dup ACKs) [{len(fast_rtx_pts)}]",
        )
        step = max(1, len(fast_rtx_pts) // max_annotations)
        for idx in range(0, len(fast_rtx_pts), step):
            x, y = fast_rtx_pts[idx]
            offset_y = 14 if idx % 2 == 0 else -18
            ax.annotate(
                "3-Dup ACK",
                xy=(x, y),
                xytext=(6, offset_y),
                textcoords="offset points",
                fontsize=7.5,
                color="#4b286d",
                arrowprops={"arrowstyle": "->", "color": "#9467bd", "lw": 0.8},
            )

    if timeout_pts:
        tx, ty = zip(*timeout_pts)
        ax.scatter(
            tx,
            ty,
            marker="X",
            s=85,
            color="#d62728",
            edgecolor="#6b0f10",
            zorder=6,
            label=f"Timeout Reset [{len(timeout_pts)}]",
        )
        step = max(1, len(timeout_pts) // max_annotations)
        for idx in range(0, len(timeout_pts), step):
            x, y = timeout_pts[idx]
            ax.annotate(
                "Timeout",
                xy=(x, y),
                xytext=(8, 12),
                textcoords="offset points",
                fontsize=7.5,
                color="#8c1616",
                arrowprops={"arrowstyle": "->", "color": "#d62728", "lw": 0.8},
            )


def plot_cwnd(
    history: Sequence[Dict[str, Any]],
    output_path: str = "cwnd_plot.png",
    title: str = "TCP Congestion Window (cwnd & ssthresh)",
) -> str:
    """Render a high-resolution sawtooth plot of cwnd and ssthresh (in MSS) over time."""
    _ensure_parent_dir(output_path)

    fig, ax = plt.subplots(figsize=(11, 6), dpi=150)

    if not history:
        ax.text(
            0.5,
            0.5,
            "No congestion control history recorded",
            ha="center",
            va="center",
            fontsize=12,
            color="#555555",
            transform=ax.transAxes,
        )
        ax.set_title(title, fontsize=13, fontweight="bold")
        ax.set_xlabel("Time (s)")
        ax.set_ylabel("Window Size (MSS)")
        fig.tight_layout()
        fig.savefig(output_path, dpi=150)
        plt.close(fig)
        return output_path

    times, cwnd_mss, ssthresh_mss, states, events = _extract_series(history)

    _shade_states(ax, times, states)

    ax.plot(
        times,
        cwnd_mss,
        color="#1f77b4",
        linewidth=2.0,
        label="cwnd (MSS)",
        zorder=3,
    )
    ax.step(
        times,
        ssthresh_mss,
        where="post",
        color="#ff7f0e",
        linestyle="--",
        linewidth=1.6,
        label="ssthresh (MSS)",
        zorder=2,
    )

    _annotate_events(ax, times, cwnd_mss, events)

    handles, labels = ax.get_legend_handles_labels()
    present_states = set(states)
    if "SLOW_START" in present_states:
        handles.append(
            mpatches.Patch(color="#d4edda", alpha=0.6, label="Slow Start")
        )
    if "CONGESTION_AVOIDANCE" in present_states:
        handles.append(
            mpatches.Patch(color="#d1ecf1", alpha=0.6, label="Congestion Avoidance")
        )
    if "FAST_RECOVERY" in present_states:
        handles.append(
            mpatches.Patch(color="#fff3cd", alpha=0.7, label="Fast Recovery")
        )

    ax.set_title(title, fontsize=13, fontweight="bold", pad=10)
    ax.set_xlabel("Time (s)", fontsize=11)
    ax.set_ylabel("Window Size (MSS)", fontsize=11)
    ax.grid(True, linestyle=":", alpha=0.55)
    ax.set_ylim(bottom=0)
    ax.legend(handles=handles, loc="upper right", fontsize=8.5, framealpha=0.92)

    fig.tight_layout()
    fig.savefig(output_path, dpi=150)
    plt.close(fig)
    return output_path


def _format_stats_box(name: str, stats: Optional[Dict[str, Any]]) -> str:
    if not stats:
        return f"{name}\n(no stats provided)"
    lines = [f"{name}"]
    key_labels = [
        ("completion_time", "Time (s)", ".3f"),
        ("throughput", "Throughput", ".1f"),
        ("throughput_kibs", "Throughput (KiB/s)", ".2f"),
        ("goodput", "Goodput", ".1f"),
        ("retransmissions", "Retransmissions", "d"),
        ("fast_rtx", "Fast Retransmits", "d"),
        ("timeouts", "Timeouts", "d"),
        ("packets_sent", "Packets Sent", "d"),
    ]
    shown = False
    for key, label, fmt in key_labels:
        if key in stats and stats[key] is not None:
            val = stats[key]
            try:
                formatted = format(val, fmt)
            except (TypeError, ValueError):
                formatted = str(val)
            lines.append(f"{label}: {formatted}")
            shown = True

    if not shown:
        for k, v in list(stats.items())[:6]:
            lines.append(f"{k}: {v}")
    return "\n".join(lines)


def plot_tahoe_vs_reno(
    reno_history: Sequence[Dict[str, Any]],
    tahoe_history: Sequence[Dict[str, Any]],
    reno_stats: Optional[Dict[str, Any]] = None,
    tahoe_stats: Optional[Dict[str, Any]] = None,
    output_path: str = "tahoe_vs_reno.png",
) -> str:
    """Render an overlaid + side-by-side comparison chart of TCP Reno vs TCP Tahoe."""
    _ensure_parent_dir(output_path)

    fig = plt.figure(figsize=(13, 8.5), dpi=150)
    gs = GridSpec(2, 2, figure=fig, height_ratios=[1.25, 1.0], hspace=0.35, wspace=0.22)

    ax_top = fig.add_subplot(gs[0, :])
    ax_reno = fig.add_subplot(gs[1, 0])
    ax_tahoe = fig.add_subplot(gs[1, 1])

    r_times, r_cwnd, r_sst, r_states, r_events = _extract_series(reno_history or [])
    t_times, t_cwnd, t_sst, t_states, t_events = _extract_series(tahoe_history or [])

    # Top: overlaid cwnd trajectory
    if r_times:
        ax_top.plot(
            r_times,
            r_cwnd,
            color="#1f77b4",
            linewidth=2.0,
            label="TCP Reno cwnd (MSS)",
        )
        r_fr = [(r_times[i], r_cwnd[i]) for i, e in enumerate(r_events) if e == "fast_retransmit"]
        if r_fr:
            fx, fy = zip(*r_fr)
            ax_top.scatter(fx, fy, marker="^", s=65, color="#1f77b4", edgecolor="black", zorder=5, label="Reno 3-Dup ACK")
    if t_times:
        ax_top.plot(
            t_times,
            t_cwnd,
            color="#d62728",
            linewidth=1.9,
            linestyle="-.",
            label="TCP Tahoe cwnd (MSS)",
        )
        t_fr = [(t_times[i], t_cwnd[i]) for i, e in enumerate(t_events) if e == "fast_retransmit"]
        if t_fr:
            fx, fy = zip(*t_fr)
            ax_top.scatter(fx, fy, marker="v", s=65, color="#d62728", edgecolor="black", zorder=5, label="Tahoe 3-Dup ACK")

    ax_top.set_title(
        "TCP Reno vs TCP Tahoe — Overlaid Congestion Window (cwnd)",
        fontsize=13,
        fontweight="bold",
    )
    ax_top.set_xlabel("Time (s)")
    ax_top.set_ylabel("cwnd (MSS)")
    ax_top.set_ylim(bottom=0)
    ax_top.grid(True, linestyle=":", alpha=0.55)
    if r_times or t_times:
        ax_top.legend(loc="upper right", fontsize=9, framealpha=0.92)

    # Bottom-left: Reno detail
    if r_times:
        _shade_states(ax_reno, r_times, r_states)
        ax_reno.plot(r_times, r_cwnd, color="#1f77b4", linewidth=1.8, label="cwnd")
        ax_reno.step(r_times, r_sst, where="post", color="#ff7f0e", linestyle="--", linewidth=1.4, label="ssthresh")
        _annotate_events(ax_reno, r_times, r_cwnd, r_events, max_annotations=3)
        ax_reno.legend(loc="upper right", fontsize=7.5, framealpha=0.9)
    ax_reno.set_title("TCP Reno (Fast Recovery)", fontsize=11, fontweight="bold")
    ax_reno.set_xlabel("Time (s)")
    ax_reno.set_ylabel("Window (MSS)")
    ax_reno.set_ylim(bottom=0)
    ax_reno.grid(True, linestyle=":", alpha=0.5)
    ax_reno.text(
        0.02,
        0.96,
        _format_stats_box("Reno Stats", reno_stats),
        transform=ax_reno.transAxes,
        va="top",
        ha="left",
        fontsize=8,
        bbox={"boxstyle": "round,pad=0.35", "facecolor": "#f8f9fa", "edgecolor": "#adb5bd", "alpha": 0.92},
    )

    # Bottom-right: Tahoe detail
    if t_times:
        _shade_states(ax_tahoe, t_times, t_states)
        ax_tahoe.plot(t_times, t_cwnd, color="#d62728", linewidth=1.8, label="cwnd")
        ax_tahoe.step(t_times, t_sst, where="post", color="#ff7f0e", linestyle="--", linewidth=1.4, label="ssthresh")
        _annotate_events(ax_tahoe, t_times, t_cwnd, t_events, max_annotations=3)
        ax_tahoe.legend(loc="upper right", fontsize=7.5, framealpha=0.9)
    ax_tahoe.set_title("TCP Tahoe (Reset to 1 MSS)", fontsize=11, fontweight="bold")
    ax_tahoe.set_xlabel("Time (s)")
    ax_tahoe.set_ylabel("Window (MSS)")
    ax_tahoe.set_ylim(bottom=0)
    ax_tahoe.grid(True, linestyle=":", alpha=0.5)
    ax_tahoe.text(
        0.02,
        0.96,
        _format_stats_box("Tahoe Stats", tahoe_stats),
        transform=ax_tahoe.transAxes,
        va="top",
        ha="left",
        fontsize=8,
        bbox={"boxstyle": "round,pad=0.35", "facecolor": "#f8f9fa", "edgecolor": "#adb5bd", "alpha": 0.92},
    )

    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return output_path
