#!/usr/bin/env python3
"""End-to-end acceptance and bonus test suite for Mini-TCP over UDP (127.0.0.1:9000)."""

from __future__ import annotations

import os
import re
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
VENV_PYTHON = ROOT_DIR / ".venv" / "bin" / "python3"
PYTHON_BIN = str(VENV_PYTHON if VENV_PYTHON.exists() else Path(sys.executable))
RECEIVER_SCRIPT = ROOT_DIR / "receiver.py"
SENDER_SCRIPT = ROOT_DIR / "sender.py"
RESULTS_PATH = ROOT_DIR / "test_results.txt"
HOST = "127.0.0.1"
PORT = 9000


class LineLogCollector:
    """Reads subprocess stdout lines in a daemon thread for non-blocking log capture."""

    def __init__(self, stream) -> None:
        self._stream = stream
        self._lock = threading.Lock()
        self._lines: List[str] = []
        self._cond = threading.Condition(self._lock)
        self._eof = False
        self._thread = threading.Thread(target=self._reader, daemon=True)
        self._thread.start()

    def _reader(self) -> None:
        try:
            while True:
                line = self._stream.readline()
                if line == "":
                    break
                with self._cond:
                    self._lines.append(line.rstrip("\r\n"))
                    self._cond.notify_all()
        except Exception:
            pass
        finally:
            with self._cond:
                self._eof = True
                self._cond.notify_all()

    def wait_for_substring(self, substr: str, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for line in self._lines:
                    if substr in line:
                        return True
                if self._eof:
                    return False
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False
                self._cond.wait(timeout=rem)

    def mark(self) -> int:
        with self._lock:
            return len(self._lines)

    def slice_since(self, idx: int) -> List[str]:
        with self._lock:
            return list(self._lines[idx:])


class InteractiveSenderProc:
    """Drives sender.py interactively over stdin/stdout pipes using prompt detection."""

    PROMPT = "Enter command: "

    def __init__(self, env: Optional[Dict[str, str]] = None) -> None:
        merged_env = os.environ.copy()
        if env:
            merged_env.update(env)
        self.proc = subprocess.Popen(
            [PYTHON_BIN, "-u", str(SENDER_SCRIPT)],
            cwd=str(ROOT_DIR),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=0,
            env=merged_env,
        )
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._buf = ""
        self._eof = False
        self._thread = threading.Thread(target=self._reader, daemon=True)
        self._thread.start()

    def _reader(self) -> None:
        assert self.proc.stdout is not None
        fd = self.proc.stdout.fileno()
        try:
            while True:
                chunk = os.read(fd, 4096)
                if not chunk:
                    break
                text = chunk.decode("utf-8", errors="replace")
                with self._cond:
                    self._buf += text
                    self._cond.notify_all()
        except Exception:
            pass
        finally:
            with self._cond:
                self._eof = True
                self._cond.notify_all()

    def wait_until_prompt(self, timeout: float = 30.0) -> str:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                idx = self._buf.find(self.PROMPT)
                if idx != -1:
                    end_idx = idx + len(self.PROMPT)
                    out = self._buf[:end_idx]
                    self._buf = self._buf[end_idx:]
                    return out
                if self._eof:
                    out = self._buf
                    self._buf = ""
                    return out
                rem = deadline - time.monotonic()
                if rem <= 0:
                    raise TimeoutError(
                        f"Timed out waiting for sender prompt. Partial buffer:\n{self._buf[-800:]}"
                    )
                self._cond.wait(timeout=rem)

    def wait_until_eof(self, timeout: float = 10.0) -> str:
        deadline = time.monotonic() + timeout
        with self._cond:
            while not self._eof:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    raise TimeoutError(
                        f"Timed out waiting for sender EOF. Partial buffer:\n{self._buf[-800:]}"
                    )
                self._cond.wait(timeout=rem)
            out = self._buf
            self._buf = ""
            return out

    def run_command(self, cmd: str, timeout: float = 60.0) -> str:
        assert self.proc.stdin is not None
        self.proc.stdin.write((cmd + "\n").encode("utf-8"))
        self.proc.stdin.flush()
        return self.wait_until_prompt(timeout=timeout)

    def exit_cleanly(self, timeout: float = 10.0) -> Tuple[str, int]:
        assert self.proc.stdin is not None
        self.proc.stdin.write(b"exit\n")
        self.proc.stdin.flush()
        out = self.wait_until_eof(timeout=timeout)
        rc = self.proc.wait(timeout=timeout)
        return out, rc

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=2.0)


def ensure_port_free(host: str, port: int) -> None:
    """Fail fast if another process is already bound to UDP 127.0.0.1:9000."""
    test_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        test_sock.bind((host, port))
    except OSError as exc:
        raise RuntimeError(
            f"UDP {host}:{port} is already occupied before tests started: {exc}"
        ) from exc
    finally:
        test_sock.close()


def start_receiver(*extra_args: str) -> Tuple[subprocess.Popen, LineLogCollector]:
    proc = subprocess.Popen(
        [PYTHON_BIN, "-u", str(RECEIVER_SCRIPT), *extra_args],
        cwd=str(ROOT_DIR),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    collector = LineLogCollector(proc.stdout)
    if not collector.wait_for_substring(f"Mini-TCP Receiver ready on port {PORT}.", timeout=8.0):
        proc.kill()
        raise RuntimeError("Receiver did not print ready message within timeout")
    return proc, collector


def stop_receiver(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=4.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2.0)


def parse_result_fields(output: str) -> Dict[str, str]:
    fields: Dict[str, str] = {}
    for line in output.splitlines():
        if ":" in line:
            left, right = line.split(":", 1)
            key = left.strip()
            if key in {
                "Mode",
                "Status",
                "File",
                "Packets Sent",
                "Completion Time",
                "Throughput",
                "Final EstRTT",
                "Integrity",
            }:
                fields[key] = right.strip()
    return fields


def parse_packet_counts(packets_sent_val: str) -> Tuple[int, int, int, int]:
    m = re.match(
        r"(\d+)\s+\(Retransmissions:\s+(\d+),\s+FastRtx:\s+(\d+),\s+Timeouts:\s+(\d+)\)",
        packets_sent_val,
    )
    if not m:
        raise AssertionError(f"Could not parse Packets Sent line: {packets_sent_val!r}")
    return int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4))


def parse_completion_seconds(time_val: str) -> float:
    m = re.match(r"([0-9.]+)\s+s", time_val)
    if not m:
        raise AssertionError(f"Could not parse Completion Time line: {time_val!r}")
    return float(m.group(1))


def static_check_no_sock_stream() -> Tuple[bool, str]:
    targets = [ROOT_DIR / "sender.py", ROOT_DIR / "receiver.py"]
    targets.extend(sorted((ROOT_DIR / "mini_tcp").glob("*.py")))
    hits: List[str] = []
    for path in targets:
        text = path.read_text(encoding="utf-8")
        for lineno, line in enumerate(text.splitlines(), start=1):
            if "SOCK_STREAM" in line:
                hits.append(f"{path.relative_to(ROOT_DIR)}:{lineno}: {line.strip()}")
    if hits:
        return False, "Found forbidden SOCK_STREAM:\n" + "\n".join(hits)
    return True, f"Checked {len(targets)} files: 0 occurrences of SOCK_STREAM."


def verify_t7_congestion_history_states() -> Tuple[bool, str]:
    """Run deterministic congestion-control check & inspect CongestionControl invariants."""
    sys.path.insert(0, str(ROOT_DIR))
    import sender as sender_mod  # noqa: E402

    # Ensure port 9000 is temporarily held by receiver or run against fresh receiver on ephemeral port
    rx_proc = subprocess.Popen(
        [PYTHON_BIN, "-u", str(RECEIVER_SCRIPT), "--port", "9011"],
        cwd=str(ROOT_DIR),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    rx_logs = LineLogCollector(rx_proc.stdout)
    try:
        if not rx_logs.wait_for_substring("Mini-TCP Receiver ready on port 9011.", timeout=8.0):
            return False, "Auxiliary receiver on port 9011 failed to start"
        res = sender_mod._run_transfer(
            filepath=str(ROOT_DIR / "sample.bin"),
            mode="gbn",
            loss=0.05,
            corrupt=0.0,
            delay_ms=15.0,
            reorder=0.0,
            server_addr=(HOST, 9011),
            algorithm="reno",
            seed=42,
            print_result=False,
            verbose=False,
        )
        history = res.get("history", [])
        states = {entry.get("state") for entry in history}
        events = {entry.get("event") for entry in history}
        timeout_resets = [
            entry for entry in history if entry.get("event") == "timeout" and entry.get("cwnd_mss") == 1.0
        ]
        ok = (
            res.get("status") == "OK"
            and "SLOW_START" in states
            and "CONGESTION_AVOIDANCE" in states
            and "fast_retransmit" in events
            and "timeout" in events
            and len(timeout_resets) > 0
        )
        detail = (
            f"status={res.get('status')}, fast_rtx={res.get('fast_rtx')}, "
            f"timeouts={res.get('timeouts')}, states={sorted(states)}, "
            f"events={sorted(events)}, timeout_resets_to_1_mss={len(timeout_resets)}"
        )
        return ok, detail
    finally:
        stop_receiver(rx_proc)


def compact_log_excerpt(lines: List[str], max_head: int = 12, max_tail: int = 18) -> str:
    if len(lines) <= max_head + max_tail + 2:
        return "\n".join(lines)
    omitted = len(lines) - (max_head + max_tail)
    return "\n".join(
        lines[:max_head]
        + [f"... ({omitted} intermediate log lines omitted for readability) ..."]
        + lines[-max_tail:]
    )


def format_section(
    test_id: str,
    command: str,
    passed: bool,
    summary: str,
    sender_out: str,
    receiver_lines: List[str],
) -> str:
    status_str = "PASS" if passed else "FAIL"
    lines = [
        "=" * 78,
        f"[{status_str}] {test_id}: {command}",
        f"Assertion Summary: {summary}",
        "-" * 78,
        "Sender Output:",
        compact_log_excerpt(sender_out.strip().splitlines(), max_head=14, max_tail=22),
        "-" * 78,
        "Receiver Logs:",
        compact_log_excerpt(receiver_lines, max_head=10, max_tail=15) if receiver_lines else "(none)",
    ]
    return "\n".join(lines)


def main() -> int:
    ensure_port_free(HOST, PORT)

    # Clean stale outputs prior to running
    for stale in ("cwnd_plot.png", "tahoe_vs_reno.png", "recv_sample.bin", "empty_test.bin", "recv_empty_test.bin"):
        p = ROOT_DIR / stale
        if p.exists():
            p.unlink()

    sections: List[str] = []
    results_summary: List[Tuple[str, bool, str]] = []

    def record(test_id: str, command: str, passed: bool, summary: str, sender_out: str, rx_lines: List[str]) -> None:
        results_summary.append((test_id, passed, summary))
        sections.append(format_section(test_id, command, passed, summary, sender_out, rx_lines))
        tag = "PASS" if passed else "FAIL"
        print(f"[{tag}] {test_id}: {summary}", flush=True)

    # Static check
    sc_ok, sc_msg = static_check_no_sock_stream()
    record("STATIC", "grep SOCK_STREAM mini_tcp/ sender.py receiver.py", sc_ok, sc_msg, sc_msg, [])

    rx_proc, rx_logs = start_receiver()
    sender = InteractiveSenderProc(env={"MINI_TCP_HEADLESS": "1"})
    try:
        banner = sender.wait_until_prompt(timeout=10.0)
        assert "Mini-TCP Sender ready." in banner, f"Unexpected sender banner: {banner!r}"

        # T1: raw 10% loss
        m_rx = rx_logs.mark()
        cmd = "send sample.bin raw 0.1 0 0 0"
        out = sender.run_command(cmd, timeout=30.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out)
        _, rtx, frtx, to = parse_packet_counts(f["Packets Sent"])
        rx_joined = "\n".join(rx_slice)
        t1_ok = (
            f.get("Mode") == "raw"
            and f.get("Status") == "OK"
            and f.get("Integrity") == "MISMATCH"
            and rtx == 0
            and "missing" in rx_joined
            and "packets)." in rx_joined
        )
        record(
            "T1",
            cmd,
            t1_ok,
            f"Status={f.get('Status')}, Retransmissions={rtx}, Integrity={f.get('Integrity')}",
            out,
            rx_slice,
        )

        # T2: gbn 0% loss
        m_rx = rx_logs.mark()
        cmd = "send sample.bin gbn 0 0 0 0"
        out = sender.run_command(cmd, timeout=30.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out)
        _, rtx, _, _ = parse_packet_counts(f["Packets Sent"])
        rx_joined = "\n".join(rx_slice)
        t2_ok = (
            f.get("Mode") == "gbn"
            and f.get("Status") == "OK"
            and rtx == 0
            and f.get("Integrity") == "MATCH"
            and "[CONN] SYN -> SYN-ACK -> ACK (ESTABLISHED)" in out
            and "[CONN] FIN -> ACK -> FIN -> ACK (TIME_WAIT -> CLOSED)" in out
            and "Saved recv_sample.bin (512000 bytes)." in rx_joined
        )
        record(
            "T2",
            cmd,
            t2_ok,
            f"Status={f.get('Status')}, Retransmissions={rtx}, Integrity={f.get('Integrity')}",
            out,
            rx_slice,
        )

        # T3: stop_and_wait 10% loss, 10ms delay
        m_rx = rx_logs.mark()
        cmd = "send sample.bin stop_and_wait 0.1 0 10 0"
        out = sender.run_command(cmd, timeout=90.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out)
        _, rtx, _, to = parse_packet_counts(f["Packets Sent"])
        t3_ok = (
            f.get("Status") == "OK"
            and f.get("Integrity") == "MATCH"
            and "[LOSS]" in out
            and "[TIMEOUT]" in out
            and "[RETRANSMIT]" in out
            and rtx > 0
            and to > 0
        )
        record(
            "T3",
            cmd,
            t3_ok,
            f"Status={f.get('Status')}, rtx={rtx}, timeouts={to}, Integrity={f.get('Integrity')}",
            out,
            rx_slice,
        )

        # T4: stop_and_wait 10% corrupt, 10ms delay
        m_rx = rx_logs.mark()
        cmd = "send sample.bin stop_and_wait 0 0.1 10 0"
        out = sender.run_command(cmd, timeout=90.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out)
        _, rtx, _, to = parse_packet_counts(f["Packets Sent"])
        rx_joined = "\n".join(rx_slice)
        t4_ok = (
            f.get("Status") == "OK"
            and f.get("Integrity") == "MATCH"
            and "[CORRUPT]" in out
            and "[TIMEOUT]" in out
            and "[RETRANSMIT]" in out
            and "[CKSUM_ERR]" in rx_joined
            and rtx > 0
            and to > 0
        )
        record(
            "T4",
            cmd,
            t4_ok,
            f"Status={f.get('Status')}, rtx={rtx}, timeouts={to}, Integrity={f.get('Integrity')}",
            out,
            rx_slice,
        )

        # T5: gbn 5% loss, 20ms delay (pipelining)
        m_rx = rx_logs.mark()
        cmd = "send sample.bin gbn 0.05 0 20 0"
        out = sender.run_command(cmd, timeout=60.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out)
        _, rtx, _, _ = parse_packet_counts(f["Packets Sent"])
        comp_s = parse_completion_seconds(f["Completion Time"])
        t5_ok = (
            f.get("Status") == "OK"
            and f.get("Integrity") == "MATCH"
            and rtx > 0
            and comp_s < 15.0
        )
        record(
            "T5",
            cmd,
            t5_ok,
            f"Status={f.get('Status')}, rtx={rtx}, Time={comp_s:.2f}s (pipelined), Integrity={f.get('Integrity')}",
            out,
            rx_slice,
        )

        # T6: gbn 10ms delay, 10% reorder
        m_rx = rx_logs.mark()
        cmd = "send sample.bin gbn 0 0 10 0.1"
        out = sender.run_command(cmd, timeout=60.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out)
        rx_joined = "\n".join(rx_slice)
        t6_ok = (
            f.get("Status") == "OK"
            and f.get("Integrity") == "MATCH"
            and "[REORDER]" in out
            and "[OUT_OF_ORDER]" in rx_joined
        )
        record(
            "T6",
            cmd,
            t6_ok,
            f"Status={f.get('Status')}, [REORDER] & [OUT_OF_ORDER] observed, Integrity={f.get('Integrity')}",
            out,
            rx_slice,
        )

        # T7: gbn 5% loss, 15ms delay -> MUST have FastRtx > 0, Timeouts > 0, and SS/CA/FR/Timeout
        cmd = "send sample.bin gbn 0.05 0 15 0"
        t7_ok = False
        t7_out = ""
        t7_rx: List[str] = []
        t7_detail = ""
        for attempt_idx in range(1, 4):
            m_rx = rx_logs.mark()
            out = sender.run_command(cmd, timeout=60.0)
            time.sleep(0.05)
            rx_slice = rx_logs.slice_since(m_rx)
            f = parse_result_fields(out)
            _, rtx, frtx, to = parse_packet_counts(f["Packets Sent"])
            cond = (
                f.get("Status") == "OK"
                and f.get("Integrity") == "MATCH"
                and "[FAST_RTX]" in out
                and "[TIMEOUT]" in out
                and frtx > 0
                and to > 0
            )
            t7_out = out
            t7_rx = rx_slice
            t7_detail = (
                f"attempt={attempt_idx}, Status={f.get('Status')}, rtx={rtx}, "
                f"FastRtx={frtx}, Timeouts={to}, Integrity={f.get('Integrity')}"
            )
            if cond:
                t7_ok = True
                break
        record("T7", cmd, t7_ok, t7_detail, t7_out, t7_rx)

        # T8: plot immediately after T7
        cmd = "plot"
        out = sender.run_command(cmd, timeout=20.0)
        cwnd_png = ROOT_DIR / "cwnd_plot.png"
        png_size = cwnd_png.stat().st_size if cwnd_png.exists() else 0
        png_magic = cwnd_png.read_bytes()[:8] if cwnd_png.exists() else b""
        png_magic_ok = png_magic == b"\x89PNG\r\n\x1a\n"
        cc_hist_ok, cc_hist_detail = verify_t7_congestion_history_states()
        t8_ok = (
            "Congestion control chart saved to cwnd_plot.png" in out
            and cwnd_png.exists()
            and png_size > 10240
            and png_magic_ok
            and cc_hist_ok
        )
        record(
            "T8",
            cmd,
            t8_ok,
            f"cwnd_plot.png size={png_size} B (>10KB), PNG valid={png_magic_ok}, history_check=({cc_hist_detail})",
            out,
            [],
        )

        # 0-byte file test
        empty_path = ROOT_DIR / "empty_test.bin"
        recv_empty_path = ROOT_DIR / "recv_empty_test.bin"
        empty_path.write_bytes(b"")
        try:
            m_rx = rx_logs.mark()
            cmd = "send empty_test.bin gbn 0 0 0 0"
            out = sender.run_command(cmd, timeout=20.0)
            time.sleep(0.05)
            rx_slice = rx_logs.slice_since(m_rx)
            f = parse_result_fields(out)
            zero_ok = (
                f.get("Status") == "OK"
                and f.get("Integrity") == "MATCH"
                and recv_empty_path.exists()
                and recv_empty_path.stat().st_size == 0
            )
            record(
                "0-BYTE",
                cmd,
                zero_ok,
                f"Status={f.get('Status')}, recv_empty_test.bin bytes={recv_empty_path.stat().st_size if recv_empty_path.exists() else -1}",
                out,
                rx_slice,
            )
        finally:
            if empty_path.exists():
                empty_path.unlink()
            if recv_empty_path.exists():
                recv_empty_path.unlink()

        # B2: Selective Repeat
        cmd = "send sample.bin sr 0.05 0 20 0"
        b2_ok = False
        b2_out = ""
        b2_rx: List[str] = []
        b2_detail = ""
        for attempt_idx in range(1, 3):
            m_rx = rx_logs.mark()
            out = sender.run_command(cmd, timeout=60.0)
            time.sleep(0.05)
            rx_slice = rx_logs.slice_since(m_rx)
            f = parse_result_fields(out)
            _, rtx, _, to = parse_packet_counts(f["Packets Sent"])
            cond = (
                f.get("Mode") == "sr"
                and f.get("Status") == "OK"
                and f.get("Integrity") == "MATCH"
                and "[RETRANSMIT] Only Seq #" in out
                and rtx > 0
                and to > 0
            )
            b2_out = out
            b2_rx = rx_slice
            b2_detail = (
                f"attempt={attempt_idx}, Status={f.get('Status')}, rtx={rtx}, "
                f"timeouts={to}, [RETRANSMIT] Only Seq # observed={('[RETRANSMIT] Only Seq #' in out)}"
            )
            if cond:
                b2_ok = True
                break
        record("B2", cmd, b2_ok, b2_detail, b2_out, b2_rx)

        # B3: compare_cc Reno vs Tahoe
        m_rx = rx_logs.mark()
        cmd = "compare_cc sample.bin 0.03 20"
        out = sender.run_command(cmd, timeout=120.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        cmp_png = ROOT_DIR / "tahoe_vs_reno.png"
        cmp_size = cmp_png.stat().st_size if cmp_png.exists() else 0
        cmp_magic = cmp_png.read_bytes()[:8] if cmp_png.exists() else b""
        b3_ok = (
            "Reno  -> Completion Time:" in out
            and "Tahoe -> Completion Time:" in out
            and "Comparison chart saved to tahoe_vs_reno.png" in out
            and cmp_png.exists()
            and cmp_size > 10240
            and cmp_magic == b"\x89PNG\r\n\x1a\n"
        )
        record(
            "B3",
            cmd,
            b3_ok,
            f"Reno & Tahoe stats printed, tahoe_vs_reno.png size={cmp_size} B",
            out,
            rx_slice,
        )

        # B4: dashboard on/off non-blocking
        m_rx = rx_logs.mark()
        out_on = sender.run_command("dashboard on", timeout=10.0)
        out_tx = sender.run_command("send sample.bin gbn 0 0 0 0", timeout=30.0)
        out_off = sender.run_command("dashboard off", timeout=10.0)
        time.sleep(0.05)
        rx_slice = rx_logs.slice_since(m_rx)
        f = parse_result_fields(out_tx)
        b4_ok = (
            "Real-time dashboard enabled." in out_on
            and f.get("Status") == "OK"
            and f.get("Integrity") == "MATCH"
            and "Real-time dashboard disabled." in out_off
        )
        record(
            "B4",
            "dashboard on -> send sample.bin gbn 0 0 0 0 -> dashboard off",
            b4_ok,
            f"Non-blocking transfer Status={f.get('Status')}, dashboard toggled cleanly",
            "\n".join([out_on, out_tx, out_off]),
            rx_slice,
        )

        # T10 part A: missing file -> INVALID_INPUT
        cmd_t10 = "send missing.bin gbn 0 0 0 0"
        out_t10_invalid = sender.run_command(cmd_t10, timeout=10.0)
        f_t10 = parse_result_fields(out_t10_invalid)

        # T9: Kill Receiver, attempt send -> 5 SYN attempts -> CONNECTION_ERROR
        stop_receiver(rx_proc)
        time.sleep(0.1)
        cmd_t9 = "send sample.bin gbn 0 0 0 0"
        out_t9 = sender.run_command(cmd_t9, timeout=20.0)
        f_t9 = parse_result_fields(out_t9)
        t9_ok = (
            f_t9.get("Status") == "CONNECTION_ERROR"
            and all(f"attempt {i}/5" in out_t9 for i in range(1, 6))
            and "Aborted." in out_t9
        )
        record(
            "T9",
            cmd_t9,
            t9_ok,
            f"5 SYN attempts logged, Status={f_t9.get('Status')}, no crash",
            out_t9,
            [],
        )

        # T10 part B: exit -> Bye.
        out_exit, rc_exit = sender.exit_cleanly(timeout=10.0)
        t10_ok = (
            f_t10.get("Status") == "INVALID_INPUT"
            and "Bye." in out_exit
            and rc_exit == 0
        )
        record(
            "T10",
            f"{cmd_t10} ; exit",
            t10_ok,
            f"Status={f_t10.get('Status')}, exit output='Bye.', returncode={rc_exit}",
            out_t10_invalid + "\n" + out_exit,
            [],
        )
    finally:
        sender.close()
        stop_receiver(rx_proc)

    # B1: Flow control & Zero Window Probe (Receiver with --buffer 4096 --read-delay 25)
    ensure_port_free(HOST, PORT)
    rx_b1, rx_b1_logs = start_receiver("--buffer", "4096", "--read-delay", "25")
    sender_b1 = InteractiveSenderProc(env={"MINI_TCP_HEADLESS": "1"})
    try:
        sender_b1.wait_until_prompt(timeout=10.0)
        m_rx = rx_b1_logs.mark()
        cmd_b1 = "send sample.bin gbn 0 0 10 0"
        out_b1 = sender_b1.run_command(cmd_b1, timeout=90.0)
        time.sleep(0.05)
        rx_slice = rx_b1_logs.slice_since(m_rx)
        f_b1 = parse_result_fields(out_b1)
        b1_ok = (
            f_b1.get("Status") == "OK"
            and f_b1.get("Integrity") == "MATCH"
            and "[FLOW] Receiver advertised rwnd = 0" in out_b1
            and "[FLOW] Sending Zero Window Probe..." in out_b1
            and "resuming transmission" in out_b1
        )
        record(
            "B1",
            f"receiver --buffer 4096 --read-delay 25 | {cmd_b1}",
            b1_ok,
            f"Status={f_b1.get('Status')}, rwnd=0 & ZWP & resume observed, Integrity={f_b1.get('Integrity')}",
            out_b1,
            rx_slice,
        )
        sender_b1.exit_cleanly(timeout=10.0)
    finally:
        sender_b1.close()
        stop_receiver(rx_b1)

    # Clean up temporary recv_sample.bin generated during tests
    recv_sample = ROOT_DIR / "recv_sample.bin"
    if recv_sample.exists():
        recv_sample.unlink()

    # Write clean report to test_results.txt
    passed_count = sum(1 for _, ok, _ in results_summary if ok)
    total_count = len(results_summary)
    header_lines = [
        "MINI-TCP ACCEPTANCE & BONUS TEST RESULTS",
        f"Python: {PYTHON_BIN}",
        f"Target: UDP {HOST}:{PORT}",
        f"Overall: {passed_count}/{total_count} PASSED",
        "",
        "Summary Table:",
    ]
    for tid, ok, summary in results_summary:
        header_lines.append(f"  - {tid:<8} | {'PASS' if ok else 'FAIL'} | {summary}")
    header_lines.append("")

    RESULTS_PATH.write_text("\n".join(header_lines + sections) + "\n", encoding="utf-8")
    print(f"\nSaved full results to {RESULTS_PATH} ({RESULTS_PATH.stat().st_size} bytes)")
    print(f"Overall: {passed_count}/{total_count} PASSED")

    return 0 if passed_count == total_count else 1


if __name__ == "__main__":
    raise SystemExit(main())
