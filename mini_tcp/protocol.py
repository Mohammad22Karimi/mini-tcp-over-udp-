"""Shared Mini-TCP protocol constants, flags, control payload codecs, and formatting helpers."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Optional

# Protocol constants
MSS = 1000
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9000
DEFAULT_RWND = 64000
MAX_SYN_RETRIES = 5
MAX_CONTROL_RETRIES = 5
INITIAL_RTO = 0.500
MIN_RTO = 0.025
MAX_RTO = 4.0
VALID_MODES = ("raw", "stop_and_wait", "gbn", "sr")

# Packet header flags (uint8 bitmask)
FLAG_SYN = 0x01
FLAG_ACK = 0x02
FLAG_FIN = 0x04
FLAG_DATA = 0x08
FLAG_META = 0x10
FLAG_REPORT = 0x20
FLAG_ZWP = 0x40
FLAG_SR_ACK = 0x80


def encode_meta(
    mode: str,
    filename: str,
    file_size: int,
    delay_ms: float = 0.0,
    total_chunks: Optional[int] = None,
    isn: int = 0,
    algorithm: str = "reno",
) -> bytes:
    """Encode transfer metadata as UTF-8 JSON bytes for a FLAG_META packet."""
    if total_chunks is None:
        total_chunks = 0 if file_size <= 0 else (file_size + MSS - 1) // MSS
    payload = {
        "mode": str(mode),
        "filename": str(filename),
        "file_size": int(file_size),
        "delay_ms": float(delay_ms),
        "total_chunks": int(total_chunks),
        "isn": int(isn),
        "algorithm": str(algorithm),
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def decode_meta(raw: bytes) -> dict[str, Any]:
    """Decode UTF-8 JSON bytes from a FLAG_META packet into a normalized dict."""
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid META payload: {exc}") from exc
    if not isinstance(obj, dict):
        raise ValueError("META payload must be a JSON object")

    required = ("mode", "filename", "file_size", "delay_ms", "total_chunks", "isn")
    for key in required:
        if key not in obj:
            raise ValueError(f"META payload missing required field: {key}")

    return {
        "mode": str(obj["mode"]),
        "filename": str(obj["filename"]),
        "file_size": int(obj["file_size"]),
        "delay_ms": float(obj["delay_ms"]),
        "total_chunks": int(obj["total_chunks"]),
        "isn": int(obj["isn"]),
        "algorithm": str(obj.get("algorithm", "reno")),
    }


def encode_report(
    bytes_received: int,
    sha256: str,
    received_chunks: int,
    expected_chunks: int,
) -> bytes:
    """Encode receiver completion report as UTF-8 JSON bytes for a FLAG_REPORT packet."""
    payload = {
        "bytes_received": int(bytes_received),
        "sha256": str(sha256),
        "received_chunks": int(received_chunks),
        "expected_chunks": int(expected_chunks),
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def decode_report(raw: bytes) -> dict[str, Any]:
    """Decode UTF-8 JSON bytes from a FLAG_REPORT packet into a normalized dict."""
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid REPORT payload: {exc}") from exc
    if not isinstance(obj, dict):
        raise ValueError("REPORT payload must be a JSON object")

    required = ("bytes_received", "sha256", "received_chunks", "expected_chunks")
    for key in required:
        if key not in obj:
            raise ValueError(f"REPORT payload missing required field: {key}")

    return {
        "bytes_received": int(obj["bytes_received"]),
        "sha256": str(obj["sha256"]),
        "received_chunks": int(obj["received_chunks"]),
        "expected_chunks": int(obj["expected_chunks"]),
    }


def compute_sha256(filepath: str) -> str:
    """Compute lowercase hexadecimal SHA-256 digest for the file at ``filepath``."""
    digest = hashlib.sha256()
    with open(filepath, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def format_result_block(
    mode: Optional[str],
    status: str,
    file_label: Optional[str],
    packets_sent: Optional[int],
    retransmissions: Optional[int],
    fast_rtx: Optional[int],
    timeouts: Optional[int],
    completion_time: Optional[float],
    throughput: Optional[float],
    goodput: Optional[float],
    est_rtt_ms: Optional[float],
    rto_ms: Optional[float],
    integrity: Optional[str],
) -> str:
    """Format the Sender summary result block matching the exact specification format."""
    def line(label: str, value: str) -> str:
        return f"{label:<16}: {value}"

    mode_val = mode if mode is not None else "-"
    status_val = status if status is not None else "-"
    file_val = file_label if file_label is not None else "-"

    if packets_sent is None:
        packets_val = "-"
    else:
        rtx = 0 if retransmissions is None else retransmissions
        frtx = 0 if fast_rtx is None else fast_rtx
        to = 0 if timeouts is None else timeouts
        packets_val = f"{packets_sent} (Retransmissions: {rtx}, FastRtx: {frtx}, Timeouts: {to})"

    time_val = f"{completion_time:.2f} s" if completion_time is not None else "-"

    tp_str = f"{throughput:.2f} KiB/s" if throughput is not None else "-"
    gp_str = f"{goodput:.2f} KiB/s" if goodput is not None else "-"
    throughput_val = f"{tp_str} | Goodput: {gp_str}"

    est_str = f"{est_rtt_ms:.1f} ms" if est_rtt_ms is not None else "-"
    rto_str = f"{rto_ms:.1f} ms" if rto_ms is not None else "-"
    rtt_val = f"{est_str} | Final RTO: {rto_str}"

    integrity_val = integrity if integrity is not None else "-"

    lines = [
        line("Mode", mode_val),
        line("Status", status_val),
        line("File", file_val),
        line("Packets Sent", packets_val),
        line("Completion Time", time_val),
        line("Throughput", throughput_val),
        line("Final EstRTT", rtt_val),
        line("Integrity", integrity_val),
    ]
    return "\n".join(lines)
