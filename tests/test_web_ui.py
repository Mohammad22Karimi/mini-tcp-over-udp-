#!/usr/bin/env python3
"""End-to-end integration tests for Mini-TCP Web UI backend (web_ui.py)."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
VENV_PYTHON = ROOT_DIR / ".venv" / "bin" / "python3"
PYTHON_BIN = str(VENV_PYTHON if VENV_PYTHON.exists() else Path(sys.executable))
WEB_UI_SCRIPT = ROOT_DIR / "web_ui.py"
FRONTEND_HTML = ROOT_DIR / "web_ui_frontend.html"
RECV_SAMPLE = ROOT_DIR / "recv_sample.bin"


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_request(
    base_url: str,
    path: str,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = 10.0,
) -> Tuple[int, Dict[str, str], bytes]:
    url = f"{base_url}{path}"
    data = None
    headers: Dict[str, str] = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers.items()), resp.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()), err.read()


def _get_json(base_url: str, path: str) -> Tuple[int, Dict[str, Any]]:
    status, _, raw = _http_request(base_url, path, method="GET")
    return status, json.loads(raw.decode("utf-8"))


def _post_json(base_url: str, path: str, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
    status, _, raw = _http_request(base_url, path, method="POST", payload=payload)
    return status, json.loads(raw.decode("utf-8"))


def _wait_for_server(base_url: str, timeout: float = 10.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_err: Optional[Exception] = None
    while time.monotonic() < deadline:
        try:
            status, state = _get_json(base_url, "/api/state")
            if status == 200 and state.get("sender", {}).get("running") and not state["sender"]["busy"]:
                return state
        except Exception as exc:
            last_err = exc
        time.sleep(0.1)
    raise RuntimeError(f"web_ui.py did not become ready within {timeout}s (last_err={last_err})")


def _wait_for_sender_idle(base_url: str, timeout: float = 20.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, state = _get_json(base_url, "/api/state")
        assert status == 200, f"Unexpected /api/state status: {status}"
        if not state["sender"]["busy"]:
            return state
        time.sleep(0.1)
    raise TimeoutError(f"Sender remained busy after {timeout}s")


def run_tests() -> None:
    port = _find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen(
        [PYTHON_BIN, "-u", str(WEB_UI_SCRIPT), "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT_DIR),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )

    try:
        initial_state = _wait_for_server(base_url, timeout=12.0)
        assert initial_state["receiver"]["running"] is True, initial_state
        assert initial_state["sender"]["running"] is True, initial_state
        assert initial_state["sender"]["busy"] is False, initial_state
        assert any(f["name"] == "sample.bin" for f in initial_state["files"]), initial_state["files"]
        print("[PASS] Startup auto-started receiver & sender and GET /api/state works")

        # 1. GET /
        status, headers, body = _http_request(base_url, "/", method="GET")
        if FRONTEND_HTML.is_file():
            assert status == 200, f"GET / returned {status}"
            assert "text/html" in headers.get("Content-Type", ""), headers
            assert len(body) > 0
            print("[PASS] GET / served web_ui_frontend.html")
        else:
            assert status == 404, f"Expected 404 when frontend missing, got {status}"
            print("[PASS] GET / returned 404 cleanly (web_ui_frontend.html not present)")

        # 2. POST /api/receiver/start & /api/receiver/cmd
        status, res = _post_json(
            base_url,
            "/api/receiver/start",
            {"buffer_bytes": 64000, "read_delay_ms": 0},
        )
        assert status == 200 and res.get("ok") is True, res
        assert res["receiver"]["running"] is True, res

        status, res = _post_json(base_url, "/api/receiver/cmd", {"command": "slow on"})
        assert status == 200 and res["receiver"]["slow_mode"] is True, res
        status, res = _post_json(base_url, "/api/receiver/cmd", {"command": "slow off"})
        assert status == 200 and res["receiver"]["slow_mode"] is False, res
        print("[PASS] POST /api/receiver/start and /api/receiver/cmd")

        # 3. Clean GBN transfer
        status, res = _post_json(
            base_url,
            "/api/sender/command",
            {"command": "send sample.bin gbn 0 0 0 0"},
        )
        assert status == 200 and res.get("ok") is True, res
        state = _wait_for_sender_idle(base_url, timeout=20.0)
        last = state["last_result"]
        assert last is not None, "Expected last_result after transfer"
        assert last["mode"] == "gbn", last
        assert last["status"] == "OK", last
        assert last["integrity"] == "MATCH", last
        assert len(state["history"]) >= 1, state["history"]
        print("[PASS] send sample.bin gbn 0 0 0 0 -> OK / MATCH")

        # 4. Plot cwnd & GET /api/charts/cwnd
        prev_mtime = state["charts"]["cwnd_mtime"]
        status, res = _post_json(base_url, "/api/sender/command", {"command": "plot"})
        assert status == 200 and res.get("ok") is True, res
        state = _wait_for_sender_idle(base_url, timeout=15.0)
        assert state["charts"]["cwnd_exists"] is True, state["charts"]
        assert state["charts"]["cwnd_mtime"] >= prev_mtime, state["charts"]

        c_status, c_headers, c_body = _http_request(base_url, "/api/charts/cwnd", method="GET")
        assert c_status == 200, f"Expected 200 PNG, got {c_status}"
        assert c_headers.get("Content-Type") == "image/png", c_headers
        assert c_body.startswith(b"\x89PNG\r\n\x1a\n"), "Invalid PNG signature"
        print("[PASS] plot + GET /api/charts/cwnd returned 200 PNG")

        # 5. Missing file -> INVALID_INPUT
        status, res = _post_json(
            base_url,
            "/api/sender/command",
            {"command": "send missing.bin gbn 0 0 0 0"},
        )
        assert status == 200 and res.get("ok") is True, res
        state = _wait_for_sender_idle(base_url, timeout=10.0)
        last = state["last_result"]
        assert last is not None and last["status"] == "INVALID_INPUT", last
        print("[PASS] send missing.bin -> INVALID_INPUT")

        # 6. Receiver stopped -> CONNECTION_ERROR
        status, res = _post_json(base_url, "/api/receiver/stop", {})
        assert status == 200 and res["receiver"]["running"] is False, res

        status, res = _post_json(
            base_url,
            "/api/sender/command",
            {"command": "send sample.bin gbn 0 0 0 0"},
        )
        assert status == 200 and res.get("ok") is True, res
        state = _wait_for_sender_idle(base_url, timeout=15.0)
        last = state["last_result"]
        assert last is not None and last["status"] == "CONNECTION_ERROR", last
        print("[PASS] receiver stop + send -> CONNECTION_ERROR")

        # 7. Logs clear & sender restart
        max_r_id = max((entry["id"] for entry in state["receiver_logs"]), default=0)
        status, inc_state = _get_json(base_url, f"/api/state?receiver_since={max_r_id}")
        assert status == 200 and inc_state["receiver_logs"] == [], inc_state["receiver_logs"]

        status, res = _post_json(base_url, "/api/logs/clear", {"clear_history": False})
        assert status == 200 and res.get("ok") is True, res

        status, res = _post_json(base_url, "/api/sender/restart", {})
        assert status == 200 and res["sender"]["running"] is True and res["sender"]["busy"] is False, res
        print("[PASS] incremental logs, /api/logs/clear, and /api/sender/restart")

    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2.0)
        if RECV_SAMPLE.exists():
            try:
                os.remove(RECV_SAMPLE)
            except OSError:
                pass


if __name__ == "__main__":
    run_tests()
    print("ALL WEB UI TESTS PASSED.")
