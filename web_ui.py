#!/usr/bin/env python3
"""Zero-dependency HTTP backend and process manager for the Mini-TCP Web UI."""

from __future__ import annotations

import argparse
import atexit
import codecs
import collections
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

ROOT_DIR = Path(__file__).resolve().parent
VENV_PYTHON = ROOT_DIR / ".venv" / "bin" / "python3"
PYTHON_BIN = str(VENV_PYTHON if VENV_PYTHON.exists() else Path(sys.executable))
RECEIVER_SCRIPT = ROOT_DIR / "receiver.py"
SENDER_SCRIPT = ROOT_DIR / "sender.py"
FRONTEND_HTML = ROOT_DIR / "web_ui_frontend.html"
CWND_PLOT_PATH = ROOT_DIR / "cwnd_plot.png"
COMPARE_PLOT_PATH = ROOT_DIR / "tahoe_vs_reno.png"

DEFAULT_UI_HOST = "127.0.0.1"
DEFAULT_UI_PORT = 8080
RECEIVER_PORT = 9000
MAX_LOG_LINES = 2000
MAX_HISTORY_ITEMS = 200
SENDER_PROMPT = "Enter command: "

_MODE_LINE_RE = re.compile(r"^Mode\s*:\s*(.*)$")
_FLOW_CFG_SLOW_RE = re.compile(
    r"^\[FLOW_CFG\]\s+slow=(on|off)\s+\(buffer=(\d+)\s+B,\s+read_delay=([0-9.]+)\s+ms\)$"
)
_FLOW_CFG_BUF_RE = re.compile(
    r"^\[FLOW_CFG\]\s+buffer=(\d+)\s+B,\s+read_delay=([0-9.]+)\s+ms$"
)

_RESULT_PREFIXES = (
    "Mode",
    "Status",
    "File",
    "Packets Sent",
    "Completion Time",
    "Throughput",
    "Final EstRTT",
    "Integrity",
)


def _now_ts() -> str:
    return time.strftime("%H:%M:%S")


def _split_kv(line: str) -> Tuple[str, str]:
    key, _, val = line.partition(":")
    return key.strip(), val.strip()


def _parse_result_block(lines: List[str]) -> Optional[Dict[str, str]]:
    """Parse the 8-line format_result_block output into structured fields."""
    if len(lines) != 8:
        return None
    kv_list = [_split_kv(line) for line in lines]
    for (label, _), expected in zip(kv_list, _RESULT_PREFIXES):
        if label != expected:
            return None

    mode_val = kv_list[0][1]
    status_val = kv_list[1][1]
    file_val = kv_list[2][1]
    packets_val = kv_list[3][1]
    time_val = kv_list[4][1]
    tp_raw = kv_list[5][1]
    rtt_raw = kv_list[6][1]
    integrity_val = kv_list[7][1]

    if "| Goodput:" in tp_raw:
        tp_part, gp_part = tp_raw.split("| Goodput:", 1)
        throughput_val = tp_part.strip()
        goodput_val = gp_part.strip()
    else:
        throughput_val = tp_raw
        goodput_val = "-"

    if "| Final RTO:" in rtt_raw:
        est_part, rto_part = rtt_raw.split("| Final RTO:", 1)
        est_rtt_val = est_part.strip()
        rto_val = rto_part.strip()
    else:
        est_rtt_val = rtt_raw
        rto_val = "-"

    return {
        "mode": mode_val,
        "status": status_val,
        "file": file_val,
        "packets_sent": packets_val,
        "completion_time": time_val,
        "throughput": throughput_val,
        "goodput": goodput_val,
        "est_rtt": est_rtt_val,
        "rto": rto_val,
        "integrity": integrity_val,
        "raw_block": "\n".join(lines),
    }


def _list_transferable_files() -> List[Dict[str, Any]]:
    """List transferable files in workspace root, excluding internal dirs/artifacts."""
    items: List[Dict[str, Any]] = []
    try:
        with os.scandir(ROOT_DIR) as it:
            for entry in it:
                name = entry.name
                if name.startswith(".") or name.startswith("recv_"):
                    continue
                if name.endswith(".png") or name.endswith(".pyc"):
                    continue
                if name in ("__pycache__", ".venv", "steps", "mini_tcp", "tests"):
                    continue
                try:
                    if not entry.is_file():
                        continue
                    size = entry.stat().st_size
                except OSError:
                    continue
                items.append({"name": name, "size": int(size)})
    except OSError:
        return []

    items.sort(key=lambda item: (0 if item["name"] == "sample.bin" else 1, item["name"].lower()))
    return items


class ProcessManager:
    """Thread-safe lifecycle, log capture, and prompt-aware IPC for receiver.py and sender.py."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._receiver_cond = threading.Condition(self._lock)
        self._sender_cond = threading.Condition(self._lock)

        self._receiver_proc: Optional[subprocess.Popen[bytes]] = None
        self._receiver_ready = False
        self._receiver_buffer_bytes = 64000
        self._receiver_read_delay_ms = 0.0
        self._receiver_slow_mode = False

        self._sender_proc: Optional[subprocess.Popen[bytes]] = None
        self._sender_busy = False
        self._sender_current_cmd = ""
        self._result_block_buf: List[str] = []

        self._next_receiver_log_id = 1
        self._next_sender_log_id = 1
        self._receiver_logs: Deque[Dict[str, Any]] = collections.deque(maxlen=MAX_LOG_LINES)
        self._sender_logs: Deque[Dict[str, Any]] = collections.deque(maxlen=MAX_LOG_LINES)

        self._last_result: Optional[Dict[str, str]] = None
        self._next_history_id = 1
        self._history: Deque[Dict[str, Any]] = collections.deque(maxlen=MAX_HISTORY_ITEMS)
        self._shutting_down = False

    def _append_receiver_log_locked(self, line: str) -> None:
        self._receiver_logs.append(
            {
                "id": self._next_receiver_log_id,
                "ts": _now_ts(),
                "line": line,
            }
        )
        self._next_receiver_log_id += 1

        if f"ready on port {RECEIVER_PORT}" in line:
            self._receiver_ready = True
            self._receiver_cond.notify_all()

        m_slow = _FLOW_CFG_SLOW_RE.match(line)
        if m_slow:
            self._receiver_slow_mode = m_slow.group(1) == "on"
            self._receiver_buffer_bytes = int(m_slow.group(2))
            self._receiver_read_delay_ms = float(m_slow.group(3))
            return

        m_buf = _FLOW_CFG_BUF_RE.match(line)
        if m_buf:
            self._receiver_buffer_bytes = int(m_buf.group(1))
            self._receiver_read_delay_ms = float(m_buf.group(2))
            self._receiver_slow_mode = self._receiver_read_delay_ms > 0.0

    def _append_sender_log_locked(self, line: str) -> None:
        self._sender_logs.append(
            {
                "id": self._next_sender_log_id,
                "ts": _now_ts(),
                "line": line,
            }
        )
        self._next_sender_log_id += 1
        self._feed_result_parser_locked(line)

    def _feed_result_parser_locked(self, line: str) -> None:
        if not self._result_block_buf:
            if _MODE_LINE_RE.match(line):
                self._result_block_buf = [line]
            return

        next_idx = len(self._result_block_buf)
        expected_prefix = _RESULT_PREFIXES[next_idx]
        label, _ = _split_kv(line)
        if label == expected_prefix:
            self._result_block_buf.append(line)
            if len(self._result_block_buf) == len(_RESULT_PREFIXES):
                parsed = _parse_result_block(self._result_block_buf)
                self._result_block_buf = []
                if parsed is not None:
                    self._last_result = parsed
                    self._history.append(
                        {
                            "id": self._next_history_id,
                            "ts": _now_ts(),
                            "command": self._sender_current_cmd,
                            "mode": parsed["mode"],
                            "status": parsed["status"],
                            "file": parsed["file"],
                            "packets_sent": parsed["packets_sent"],
                            "completion_time": parsed["completion_time"],
                            "throughput": parsed["throughput"],
                            "goodput": parsed["goodput"],
                            "est_rtt": parsed["est_rtt"],
                            "rto": parsed["rto"],
                            "integrity": parsed["integrity"],
                        }
                    )
                    self._next_history_id += 1
        else:
            self._result_block_buf = [line] if _MODE_LINE_RE.match(line) else []

    def _receiver_reader(self, proc: subprocess.Popen[bytes]) -> None:
        assert proc.stdout is not None
        fd = proc.stdout.fileno()
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        buf = ""
        try:
            while True:
                chunk = os.read(fd, 4096)
                if not chunk:
                    break
                buf += decoder.decode(chunk, final=False)
                lines = buf.splitlines(keepends=True)
                buf = ""
                with self._receiver_cond:
                    for part in lines:
                        if part.endswith("\n") or part.endswith("\r"):
                            self._append_receiver_log_locked(part.rstrip("\r\n"))
                        else:
                            buf = part
        except OSError:
            pass
        finally:
            tail = buf + decoder.decode(b"", final=True)
            try:
                proc.wait(timeout=0.5)
            except Exception:
                pass
            with self._receiver_cond:
                if tail.strip():
                    self._append_receiver_log_locked(tail.rstrip("\r\n"))
                if self._receiver_proc is proc:
                    self._receiver_proc = None
                    self._receiver_ready = False
                self._receiver_cond.notify_all()

    def _sender_reader(self, proc: subprocess.Popen[bytes]) -> None:
        assert proc.stdout is not None
        fd = proc.stdout.fileno()
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        buf = ""
        try:
            while True:
                chunk = os.read(fd, 4096)
                if not chunk:
                    break
                buf += decoder.decode(chunk, final=False)
                with self._sender_cond:
                    while "\n" in buf:
                        line, buf = buf.split("\n", 1)
                        line = line.rstrip("\r")
                        if line.startswith(SENDER_PROMPT):
                            line = line[len(SENDER_PROMPT) :]
                        self._append_sender_log_locked(line)

                    if buf.endswith(SENDER_PROMPT):
                        prefix = buf[: -len(SENDER_PROMPT)].rstrip("\r")
                        if prefix:
                            self._append_sender_log_locked(prefix)
                        buf = ""
                        self._sender_busy = False
                        self._sender_cond.notify_all()
        except OSError:
            pass
        finally:
            tail = buf + decoder.decode(b"", final=True)
            try:
                proc.wait(timeout=0.5)
            except Exception:
                pass
            with self._sender_cond:
                if tail:
                    cleaned = tail.rstrip("\r\n")
                    if cleaned.startswith(SENDER_PROMPT):
                        cleaned = cleaned[len(SENDER_PROMPT) :]
                    if cleaned:
                        self._append_sender_log_locked(cleaned)
                if self._sender_proc is proc:
                    self._sender_proc = None
                    self._sender_busy = False
                    self._result_block_buf = []
                self._sender_cond.notify_all()

    @staticmethod
    def _terminate_proc(proc: Optional[subprocess.Popen[bytes]], timeout: float = 2.0) -> None:
        if proc is None:
            return
        if proc.stdin is not None:
            try:
                proc.stdin.close()
            except OSError:
                pass
        if proc.poll() is None:
            try:
                proc.terminate()
            except OSError:
                pass
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                except OSError:
                    pass
                try:
                    proc.wait(timeout=1.0)
                except Exception:
                    pass

    def _spawn_env(self) -> Dict[str, str]:
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        return env

    def start_receiver(
        self,
        buffer_bytes: int = 64000,
        read_delay_ms: float = 0.0,
        wait_timeout: float = 2.0,
    ) -> Tuple[bool, str]:
        self.stop_receiver()

        with self._receiver_cond:
            if self._shutting_down:
                return False, "Server is shutting down"
            self._receiver_ready = False
            self._receiver_buffer_bytes = int(buffer_bytes)
            self._receiver_read_delay_ms = float(read_delay_ms)
            self._receiver_slow_mode = float(read_delay_ms) > 0.0

            proc = subprocess.Popen(
                [
                    PYTHON_BIN,
                    "-u",
                    str(RECEIVER_SCRIPT),
                    "--buffer",
                    str(int(buffer_bytes)),
                    "--read-delay",
                    str(float(read_delay_ms)),
                ],
                cwd=str(ROOT_DIR),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                bufsize=0,
                env=self._spawn_env(),
            )
            self._receiver_proc = proc
            threading.Thread(
                target=self._receiver_reader,
                args=(proc,),
                name="WebUIRecvReader",
                daemon=True,
            ).start()

            deadline = time.monotonic() + wait_timeout
            while not self._receiver_ready:
                if self._receiver_proc is not proc or proc.poll() is not None:
                    return False, "receiver.py exited before becoming ready"
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False, f"Timed out waiting for receiver ready on port {RECEIVER_PORT}"
                self._receiver_cond.wait(timeout=rem)

        return True, ""

    def stop_receiver(self) -> None:
        with self._receiver_cond:
            proc = self._receiver_proc
            self._receiver_proc = None
            self._receiver_ready = False
            self._receiver_cond.notify_all()
        self._terminate_proc(proc)

    def send_receiver_cmd(self, command: str) -> Tuple[bool, int, str]:
        cleaned = command.strip()
        tokens = cleaned.split()
        if not tokens:
            return False, HTTPStatus.BAD_REQUEST, "Empty receiver command"

        cmd = tokens[0].lower()
        new_slow: Optional[bool] = None
        new_buf: Optional[int] = None
        new_delay: Optional[float] = None

        if cmd == "slow" and len(tokens) == 2 and tokens[1].lower() in ("on", "off"):
            new_slow = tokens[1].lower() == "on"
        elif cmd == "buffer" and len(tokens) == 3:
            try:
                new_buf = int(tokens[1])
                new_delay = float(tokens[2])
            except ValueError:
                return False, HTTPStatus.BAD_REQUEST, "Invalid buffer arguments"
            if new_buf <= 0 or new_delay < 0:
                return False, HTTPStatus.BAD_REQUEST, "Buffer capacity must be > 0 and delay >= 0"
        else:
            return (
                False,
                HTTPStatus.BAD_REQUEST,
                "Supported receiver commands: 'slow on', 'slow off', 'buffer <bytes> <delay_ms>'",
            )

        with self._receiver_cond:
            proc = self._receiver_proc
            if proc is None or proc.poll() is not None or proc.stdin is None:
                return False, HTTPStatus.CONFLICT, "Receiver is not running"
            try:
                proc.stdin.write((cleaned + "\n").encode("utf-8"))
                proc.stdin.flush()
            except OSError as exc:
                return False, HTTPStatus.INTERNAL_SERVER_ERROR, f"Failed writing to receiver stdin: {exc}"

            if new_slow is not None:
                self._receiver_slow_mode = new_slow
                if new_slow:
                    if self._receiver_read_delay_ms <= 0.0:
                        self._receiver_read_delay_ms = 50.0
                else:
                    self._receiver_read_delay_ms = 0.0
            elif new_buf is not None and new_delay is not None:
                self._receiver_buffer_bytes = new_buf
                self._receiver_read_delay_ms = new_delay
                self._receiver_slow_mode = new_delay > 0.0

        return True, HTTPStatus.OK, ""

    def start_sender(self, wait_timeout: float = 5.0) -> Tuple[bool, str]:
        with self._sender_cond:
            if self._shutting_down:
                return False, "Server is shutting down"
            if self._sender_proc is not None and self._sender_proc.poll() is None:
                deadline = time.monotonic() + wait_timeout
                while self._sender_busy and self._sender_proc is not None and self._sender_proc.poll() is None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        return False, "Sender is busy"
                    self._sender_cond.wait(timeout=rem)
                if self._sender_proc is not None and self._sender_proc.poll() is None:
                    return True, ""

            self._sender_busy = True
            self._sender_current_cmd = ""
            self._result_block_buf = []
            proc = subprocess.Popen(
                [PYTHON_BIN, "-u", str(SENDER_SCRIPT)],
                cwd=str(ROOT_DIR),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                bufsize=0,
                env=self._spawn_env(),
            )
            self._sender_proc = proc
            threading.Thread(
                target=self._sender_reader,
                args=(proc,),
                name="WebUISenderReader",
                daemon=True,
            ).start()

            deadline = time.monotonic() + wait_timeout
            while self._sender_busy:
                if self._sender_proc is not proc or proc.poll() is not None:
                    return False, "sender.py exited during startup"
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False, "Timed out waiting for sender prompt"
                self._sender_cond.wait(timeout=rem)

        return True, ""

    def stop_sender(self) -> None:
        with self._sender_cond:
            proc = self._sender_proc
            self._sender_proc = None
            self._sender_busy = False
            self._result_block_buf = []
            self._sender_cond.notify_all()
        self._terminate_proc(proc)

    def restart_sender(self) -> Tuple[bool, str]:
        self.stop_sender()
        return self.start_sender()

    def send_sender_command(self, command: str) -> Tuple[bool, int, str]:
        cleaned = command.strip()
        if not cleaned or "\n" in cleaned or "\r" in cleaned:
            return False, HTTPStatus.BAD_REQUEST, "Command must be a single non-empty line"

        with self._sender_cond:
            proc = self._sender_proc
            if proc is None or proc.poll() is not None:
                need_start = True
            else:
                need_start = False
                if self._sender_busy:
                    return False, HTTPStatus.CONFLICT, "Sender is currently busy"

        if need_start:
            ok, err = self.start_sender()
            if not ok:
                return False, HTTPStatus.INTERNAL_SERVER_ERROR, err

        with self._sender_cond:
            proc = self._sender_proc
            if proc is None or proc.poll() is not None or proc.stdin is None:
                return False, HTTPStatus.INTERNAL_SERVER_ERROR, "Sender is not running"
            if self._sender_busy:
                return False, HTTPStatus.CONFLICT, "Sender is currently busy"

            self._sender_busy = True
            self._sender_current_cmd = cleaned
            self._result_block_buf = []
            self._append_sender_log_locked(f"> {cleaned}")
            try:
                proc.stdin.write((cleaned + "\n").encode("utf-8"))
                proc.stdin.flush()
            except OSError as exc:
                self._sender_busy = False
                self._sender_cond.notify_all()
                return False, HTTPStatus.INTERNAL_SERVER_ERROR, f"Failed writing to sender stdin: {exc}"

        return True, HTTPStatus.OK, ""

    def clear_logs(self, clear_history: bool = False) -> None:
        with self._lock:
            self._receiver_logs.clear()
            self._sender_logs.clear()
            if clear_history:
                self._history.clear()
                self._last_result = None

    def get_receiver_status(self) -> Dict[str, Any]:
        with self._lock:
            proc = self._receiver_proc
            running = proc is not None and proc.poll() is None
            return {
                "running": running,
                "pid": proc.pid if running and proc is not None else None,
                "buffer_bytes": self._receiver_buffer_bytes,
                "read_delay_ms": self._receiver_read_delay_ms,
                "slow_mode": self._receiver_slow_mode,
            }

    def get_sender_status(self) -> Dict[str, Any]:
        with self._lock:
            proc = self._sender_proc
            running = proc is not None and proc.poll() is None
            return {
                "running": running,
                "busy": self._sender_busy if running else False,
                "pid": proc.pid if running and proc is not None else None,
            }

    def get_state(self, receiver_since: int = 0, sender_since: int = 0) -> Dict[str, Any]:
        with self._lock:
            r_proc = self._receiver_proc
            r_running = r_proc is not None and r_proc.poll() is None
            s_proc = self._sender_proc
            s_running = s_proc is not None and s_proc.poll() is None

            r_logs = [entry for entry in self._receiver_logs if entry["id"] > receiver_since]
            s_logs = [entry for entry in self._sender_logs if entry["id"] > sender_since]
            last_result = dict(self._last_result) if self._last_result is not None else None
            history = list(self._history)

            receiver_state = {
                "running": r_running,
                "pid": r_proc.pid if r_running and r_proc is not None else None,
                "buffer_bytes": self._receiver_buffer_bytes,
                "read_delay_ms": self._receiver_read_delay_ms,
                "slow_mode": self._receiver_slow_mode,
            }
            sender_state = {
                "running": s_running,
                "busy": self._sender_busy if s_running else False,
                "pid": s_proc.pid if s_running and s_proc is not None else None,
            }

        cwnd_exists = CWND_PLOT_PATH.is_file()
        cwnd_mtime = CWND_PLOT_PATH.stat().st_mtime if cwnd_exists else 0.0
        compare_exists = COMPARE_PLOT_PATH.is_file()
        compare_mtime = COMPARE_PLOT_PATH.stat().st_mtime if compare_exists else 0.0

        return {
            "receiver": receiver_state,
            "sender": sender_state,
            "receiver_logs": r_logs,
            "sender_logs": s_logs,
            "last_result": last_result,
            "history": history,
            "charts": {
                "cwnd_exists": cwnd_exists,
                "cwnd_mtime": cwnd_mtime,
                "compare_exists": compare_exists,
                "compare_mtime": compare_mtime,
            },
            "files": _list_transferable_files(),
        }

    def start_all(self) -> None:
        self.start_receiver()
        self.start_sender()

    def shutdown(self) -> None:
        with self._lock:
            self._shutting_down = True
        self.stop_sender()
        self.stop_receiver()


def _parse_int_param(qs: Dict[str, List[str]], name: str, default: int = 0) -> int:
    vals = qs.get(name)
    if not vals:
        return default
    try:
        return int(vals[0])
    except ValueError:
        return default


class WebUIHandler(BaseHTTPRequestHandler):
    """HTTP request handler implementing the Mini-TCP Web UI REST API."""

    protocol_version = "HTTP/1.1"
    manager: ProcessManager

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_bytes(
        self,
        status: int,
        content_type: str,
        body: bytes,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, "application/json; charset=utf-8", body)

    def _read_json_body(self) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        raw_len = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_len)
        except ValueError:
            return None, "Invalid Content-Length"
        if length == 0:
            return {}, None
        if length < 0 or length > 1_048_576:
            return None, "Request body too large"
        raw = self.rfile.read(length)
        if not raw.strip():
            return {}, None
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, f"Invalid JSON body: {exc}"
        if not isinstance(obj, dict):
            return None, "JSON body must be an object"
        return obj, None

    def _serve_png(self, path: Path, missing_msg: str) -> None:
        if not path.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"error": missing_msg})
            return
        try:
            data = path.read_bytes()
        except OSError as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return
        self._send_bytes(HTTPStatus.OK, "image/png", data)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/":
            if not FRONTEND_HTML.is_file():
                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": "web_ui_frontend.html not found"},
                )
                return
            try:
                html = FRONTEND_HTML.read_bytes()
            except OSError as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
                return
            self._send_bytes(HTTPStatus.OK, "text/html; charset=utf-8", html)
            return

        if path == "/api/state":
            qs = parse_qs(parsed.query)
            r_since = _parse_int_param(qs, "receiver_since", 0)
            s_since = _parse_int_param(qs, "sender_since", 0)
            state = self.server.manager.get_state(receiver_since=r_since, sender_since=s_since)  # type: ignore[attr-defined]
            self._send_json(HTTPStatus.OK, state)
            return

        if path == "/api/charts/cwnd":
            self._serve_png(CWND_PLOT_PATH, "cwnd_plot.png not found")
            return

        if path == "/api/charts/compare":
            self._serve_png(COMPARE_PLOT_PATH, "tahoe_vs_reno.png not found")
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        body, err = self._read_json_body()
        if err is not None or body is None:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": err or "Invalid JSON"})
            return

        mgr: ProcessManager = self.server.manager  # type: ignore[attr-defined]

        if path == "/api/receiver/start":
            try:
                buffer_bytes = int(body.get("buffer_bytes", 64000))
                read_delay_ms = float(body.get("read_delay_ms", 0.0))
            except (TypeError, ValueError):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "buffer_bytes must be int and read_delay_ms must be float"},
                )
                return
            if buffer_bytes <= 0 or read_delay_ms < 0:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "buffer_bytes must be > 0 and read_delay_ms >= 0"},
                )
                return
            ok, msg = mgr.start_receiver(buffer_bytes=buffer_bytes, read_delay_ms=read_delay_ms)
            if not ok:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": msg})
                return
            self._send_json(HTTPStatus.OK, {"ok": True, "receiver": mgr.get_receiver_status()})
            return

        if path == "/api/receiver/stop":
            mgr.stop_receiver()
            self._send_json(HTTPStatus.OK, {"ok": True, "receiver": mgr.get_receiver_status()})
            return

        if path == "/api/receiver/cmd":
            cmd = body.get("command")
            if not isinstance(cmd, str):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing string 'command'"})
                return
            ok, status, msg = mgr.send_receiver_cmd(cmd)
            if not ok:
                self._send_json(status, {"error": msg})
                return
            self._send_json(HTTPStatus.OK, {"ok": True, "receiver": mgr.get_receiver_status()})
            return

        if path == "/api/sender/command":
            cmd = body.get("command")
            if not isinstance(cmd, str):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing string 'command'"})
                return
            ok, status, msg = mgr.send_sender_command(cmd)
            if not ok:
                self._send_json(status, {"error": msg})
                return
            self._send_json(HTTPStatus.OK, {"ok": True, "sender": mgr.get_sender_status()})
            return

        if path == "/api/sender/restart":
            ok, msg = mgr.restart_sender()
            if not ok:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": msg})
                return
            self._send_json(HTTPStatus.OK, {"ok": True, "sender": mgr.get_sender_status()})
            return

        if path == "/api/logs/clear":
            clear_history = bool(body.get("clear_history", False))
            mgr.clear_logs(clear_history=clear_history)
            self._send_json(HTTPStatus.OK, {"ok": True})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})


class MiniTCPWebServer(ThreadingHTTPServer):
    """Threaded HTTP server carrying a shared ProcessManager instance."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: Tuple[str, int],
        manager: ProcessManager,
    ) -> None:
        self.manager = manager
        super().__init__(server_address, WebUIHandler)


def run_server(
    host: str = DEFAULT_UI_HOST,
    port: int = DEFAULT_UI_PORT,
    auto_start: bool = True,
) -> None:
    manager = ProcessManager()
    atexit.register(manager.shutdown)

    if threading.current_thread() is threading.main_thread():
        def _handle_sig(signum: int, frame: Any) -> None:
            raise KeyboardInterrupt

        signal.signal(signal.SIGINT, _handle_sig)
        signal.signal(signal.SIGTERM, _handle_sig)

    if auto_start:
        manager.start_all()

    server = MiniTCPWebServer((host, port), manager)
    print(f"Mini-TCP Web UI listening on http://{host}:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        manager.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini-TCP Web UI Server")
    parser.add_argument("--host", default=DEFAULT_UI_HOST, help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_UI_PORT, help="Bind port (default: 8080)")
    parser.add_argument(
        "--no-auto-start",
        action="store_true",
        help="Do not auto-start receiver.py and sender.py on startup",
    )
    args = parser.parse_args()
    run_server(host=args.host, port=args.port, auto_start=not args.no_auto_start)


if __name__ == "__main__":
    main()
