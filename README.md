# Mini-TCP over UDP (Phase 2 — Computer Networks)

**University of Isfahan** — Faculty of Computer Engineering  
**Course:** Computer Networks (Dr. Ahmadreza Montazerolghaem)  
**Project:** Phase 2 — Reliable Data Transfer, Pipelining, Congestion Control & Connection Management over UDP (`SOCK_DGRAM` only)

---

## 1. Project Overview

**Mini-TCP** is a reliable, connection-oriented transport protocol implemented completely in user space over **UDP datagram sockets (`socket.SOCK_DGRAM`)** without using `SOCK_STREAM` anywhere in the codebase. It consists of two independent console applications—[`receiver.py`](receiver.py) (Terminal 1) and [`sender.py`](sender.py) (Terminal 2)—communicating over an `UnreliableChannel` simulator capable of injecting packet loss, 1-bit corruption, one-way propagation delay, and bounded packet reordering.

Key protocol constants (defined in [`mini_tcp/protocol.py`](mini_tcp/protocol.py)):

| Constant | Value | Meaning |
| --- | --- | --- |
| `MSS` | `1000` bytes | Maximum Segment Size for file chunks |
| `DEFAULT_HOST` | `"127.0.0.1"` | Default loopback host |
| `DEFAULT_PORT` | `9000` | Default receiver UDP port |
| `DEFAULT_RWND` | `64000` bytes | Default receive buffer capacity |
| `MAX_SYN_RETRIES` | `5` | Maximum SYN handshake attempts |
| `MAX_CONTROL_RETRIES` | `5` | Maximum META / FIN control retries |
| `INITIAL_RTO` | `0.500` s (`500 ms`) | Initial Retransmission Timeout before first RTT sample |
| `MIN_RTO` | `0.025` s (`25 ms`) | Lower bound on dynamic RTO |
| `MAX_RTO` | `4.0` s (`4000 ms`) | Upper bound on dynamic RTO |
| `VALID_MODES` | `("raw", "stop_and_wait", "gbn", "sr")` | Supported transfer modes |

---

## 2. Prerequisites & Setup

- **Python:** 3.10 or newer
- **Virtual environment:** `.venv`
- **Dependencies:** `matplotlib` (listed in [`requirements.txt`](requirements.txt))

### Installation & Sample Data Generation

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python3 generate_sample.py
```

`generate_sample.py` creates a deterministic 512,000-byte `sample.bin` (512 chunks at `MSS = 1000`, PRNG seed `20260405`, SHA-256 `1f5e53470e053018ce411175ee448e8d064b3431dc0775c6d56dac39d76f8a64`).

---

## 3. Running the System

Open two terminals in the project root directory.

### Terminal 1 — Receiver

```bash
.venv/bin/python3 receiver.py
```

When ready, it binds UDP port `9000` and prints:

```text
Mini-TCP Receiver ready on port 9000.
```

Optional CLI flags (all optional; zero required args):

- `--host <ip>` (default `127.0.0.1`)
- `--port <port>` (default `9000`)
- `--buffer <bytes>` (default `64000`) — Receive buffer capacity for B1 flow-control backpressure
- `--read-delay <ms>` (default `0.0`) — Background reader drain delay in ms
- `--read-chunk <bytes>` (default `4096`) — Drain chunk size per reader tick

Interactive runtime stdin commands supported by `receiver.py`:

- `slow on` / `slow off` — Toggles slow reader (`50.0 ms` vs `0.0 ms`)
- `buffer <bytes> <read_delay_ms>` — Dynamically updates `ReceiveBuffer` capacity and drain delay

Received files are saved sequentially as `recv_<basename>` (including 0-byte files).

### Terminal 2 — Sender

```bash
.venv/bin/python3 sender.py
```

Optional CLI flags: `--host <ip>` (default `127.0.0.1`), `--port <port>` (default `9000`).

Interactive REPL commands:

| Command | Description |
| --- | --- |
| `send <file> <mode> <loss> <corrupt> <delay_ms> <reorder>` | Transfer `<file>` using mode `raw`, `stop_and_wait`, `gbn`, or `sr` with channel probabilities in `[0, 1]` and `delay_ms >= 0`. |
| `plot` | Save the congestion window trajectory of the last `gbn`/`sr` transfer to `cwnd_plot.png`. |
| `compare_cc <file> <loss> <delay_ms>` | Run deterministic TCP Reno vs TCP Tahoe transfers under identical fault schedules and save `tahoe_vs_reno.png`. |
| `dashboard on` / `dashboard off` | Enable or disable the non-blocking real-time matplotlib dashboard (`B4`). |
| `exit` / `quit` | Print `Bye.` and exit cleanly. |

### Interactive Local Web UI (Optional Visual Control Panel)

To control and observe the real `receiver.py` and `sender.py` processes from your browser (presets `T1`–`T10`, `B1`–`B4`, dual live consoles, KPI cards, and congestion charts):

```bash
.venv/bin/python3 web_ui.py
```

Then open `http://127.0.0.1:8080` in your browser (supports optional `--host` and `--port`).

![Mini-TCP Web UI](web_ui_preview.png)

---

## 4. Custom 17-Byte Header & Framing

Defined in [`mini_tcp/packet.py`](mini_tcp/packet.py) using `struct.Struct("!IIBIHH")` (big-endian network byte order, `HEADER_SIZE = 17` bytes):

| Offset | Field | Format | Size | Type | Description |
| --- | --- | --- | --- | --- | --- |
| `0..3` | `seq_num` | `I` | 4 bytes | `uint32` | Sequence number (`ISN` for `SYN`, `ISN + rel_seq` for `DATA` chunks `1..N`, `ISN + N + 1` for `FIN`) |
| `4..7` | `ack_num` | `I` | 4 bytes | `uint32` | Cumulative ACK (`ISN + expected_seq`) in `SW`/`GBN`, or individual segment `seq_num` in `SR` |
| `8` | `flags` | `B` | 1 byte | `uint8` | Bitmask of protocol control/data flags |
| `9..12` | `window` | `I` | 4 bytes | `uint32` | Receiver advertised flow-control window (`rwnd`) in bytes |
| `13..14` | `payload_len` | `H` | 2 bytes | `uint16` | Payload length in bytes (`0` for pure control packets; max `65535`) |
| `15..16` | `checksum` | `H` | 2 bytes | `uint16` | 16-bit Internet Checksum over 17-byte header (with `checksum=0`) + payload |

### Flag Bitmasks (`mini_tcp/protocol.py`)

| Flag Constant | Hex Mask | Binary | Purpose |
| --- | --- | --- | --- |
| `FLAG_SYN` | `0x01` | `0000_0001` | Connection initiation (`SYN` / `SYN-ACK`) |
| `FLAG_ACK` | `0x02` | `0000_0010` | Acknowledgment |
| `FLAG_FIN` | `0x04` | `0000_0100` | Connection teardown |
| `FLAG_DATA` | `0x08` | `0000_1000` | File data chunk (subject to channel fault simulation) |
| `FLAG_META` | `0x10` | `0001_0000` | JSON transfer metadata (`mode`, `filename`, `file_size`, `delay_ms`, `total_chunks`, `isn`, `algorithm`) |
| `FLAG_REPORT` | `0x20` | `0010_0000` | JSON receiver completion report (`bytes_received`, `sha256`, `received_chunks`, `expected_chunks`) |
| `FLAG_ZWP` | `0x40` | `0100_0000` | Zero Window Probe (`B1` flow-control probe; never written to disk) |
| `FLAG_SR_ACK` | `0x80` | `1000_0000` | Selective Repeat individual packet ACK (`B2`) |

### 16-Bit Internet Checksum

`compute_checksum(data)` pads odd-length byte buffers with `0x00`, sums 16-bit big-endian words, folds carries (`(total & 0xFFFF) + (total >> 16)`), and takes the 16-bit one's complement (`(~total) & 0xFFFF`). `Packet.unpack(raw)` returns `(Packet, checksum_ok)` safely without raising on truncated or malformed datagrams.

---

## 5. Mandatory Features (`M1`–`M7`)

| ID | Feature | Implementation Details |
| --- | --- | --- |
| **M1** | **UDP Socket & Custom Header** | Strictly `socket.SOCK_DGRAM` in `sender.py` and `receiver.py`; 17-byte `!IIBIHH` header + 16-bit Internet Checksum in `mini_tcp/packet.py`. |
| **M2** | **Unreliable Channel Simulator** | `UnreliableChannel` in `mini_tcp/channel.py` using `heapq`, `threading.Condition`, and a background worker thread for non-blocking `send_packet()`. Injects `loss`, 1-bit post-checksum `corrupt`, one-way `delay_ms`, and bounded `reorder` (`hold_ms = max(12.0, min(delay_ms + 10.0, 35.0))`) on `FLAG_DATA` packets, plus deterministic `fault_schedule` / `seed`. |
| **M3** | **Connection Management** | 3-way handshake (`SYN` → `SYN-ACK` → `ACK`, up to `MAX_SYN_RETRIES = 5`) + reliable `FLAG_META` exchange, and `FIN` → `FLAG_REPORT` + `FIN\|ACK` → `ACK` → `TIME_WAIT` (`min(0.25, max(0.05, 2.0 * rto))`) teardown with duplicate control handling. |
| **M4** | **Stop-and-Wait & Dynamic RTT/RTO** | `RTTEstimator` in `mini_tcp/rtt.py` implementing RFC 6298 + Karn's algorithm (ignores retransmitted samples): first sample `EstRTT = SampleRTT`, `DevRTT = SampleRTT / 2`; subsequent `EstRTT = 0.875 * EstRTT + 0.125 * SampleRTT`, `DevRTT = 0.75 * DevRTT + 0.25 * |SampleRTT - EstRTT_old|`, `RTO = clamp(EstRTT + 4 * DevRTT, 0.025, 4.0)`, exponential backoff `2x` on timeout. |
| **M5** | **Pipelining (Go-Back-N) & Fast Retransmit** | Sliding window `[send_base, send_base + win_pkts)` with single oldest-unacked base timer, cumulative ACKs, receiver `[OUT_OF_ORDER]` discard + duplicate ACK, and 3-duplicate-ACK `[FAST_RTX]` before RTO expiration. |
| **M6** | **TCP Reno Congestion Control & Plotting** | `CongestionControl` in `mini_tcp/congestion.py` (initial `cwnd = 1 MSS = 1000 B`, `ssthresh = 16 MSS = 16000 B`): `SLOW_START` (`cwnd += MSS`), `CONGESTION_AVOIDANCE` (`cwnd += MSS² / cwnd`), 3 dup ACKs (`ssthresh = max(cwnd // 2, MSS)`, Reno enters `FAST_RECOVERY` with `cwnd = ssthresh + 3 * MSS`), timeout resets `cwnd = MSS` and `SLOW_START`. `plot_cwnd()` (`mini_tcp/plots.py`, Agg backend) generates `cwnd_plot.png`. |
| **M7** | **CLI REPL, Result Block & Fault Resilience** | Interactive REPL in `sender.py`, `format_result_block()` metrics (`Packets Sent`, `Retransmissions`, `FastRtx`, `Timeouts`, `Throughput`, `Goodput`, `Final EstRTT`, `Final RTO`, `Integrity`), `INVALID_INPUT` pre-validation, and graceful `CONNECTION_ERROR` without crashing. |

---

## 6. Bonus Features (`B1`–`B4`)

| ID | Feature | Implementation Details |
| --- | --- | --- |
| **B1** | **Flow Control (`rwnd`) & Zero Window Probe** | `ReceiveBuffer` (`mini_tcp/flow_control.py`) tracks bounded capacity and drains chunks every `read_delay_ms` on a background thread. Receiver advertises `rwnd = capacity - buffered_bytes` (returning `0` when free space `< MSS` for Silly Window Syndrome avoidance) in every ACK. Sender enforces `min(cwnd, rwnd)` via `_effective_window_packets()` and sends `FLAG_ZWP` probes (every `50 ms`) when `rwnd` cannot fit the next segment; `receiver.py` replies with updated `rwnd` and never writes `FLAG_ZWP` to disk. |
| **B2** | **Selective Repeat (`sr`)** | `ReorderBuffer` (`mini_tcp/selective_repeat.py`, `max_window_chunks = 64`) buffers healthy out-of-order segments and delivers contiguous ranges to disk. Receiver emits `FLAG_ACK \| FLAG_SR_ACK` per segment; Sender maintains per-packet `in_flight` timers and retransmits **only** the timed-out segment (`[TIMEOUT] Seq #X -> [RETRANSMIT] Only Seq #X`). |
| **B3** | **TCP Tahoe vs TCP Reno Comparison** | `compare_cc <file> <loss> <delay_ms>` builds a deterministic `(rel_seq, attempt)` drop schedule (`seed=2025`), runs both `algorithm="reno"` and `algorithm="tahoe"` (`cwnd` resets to `1 MSS` on 3 dup ACKs in Tahoe vs Fast Recovery in Reno), prints comparison stats, and saves `tahoe_vs_reno.png` via `plot_tahoe_vs_reno()`. |
| **B4** | **Non-Blocking Real-Time Dashboard** | `DashboardController` (`mini_tcp/dashboard.py`) spawns `mini_tcp/dashboard_viewer.py` over `subprocess.Popen(..., stdin=subprocess.PIPE)` (no `SOCK_STREAM`) and streams JSON lines from a bounded queue (`maxsize=32`, drop-oldest) on a daemon thread so transfers never block. Headless-safe. |

---

## 7. Acceptance Tests (`T1`–`T10`) & Bonus Verification

| Test | Sender Command / Action | Expected Behavior & Assertions |
| --- | --- | --- |
| **T1** | `send sample.bin raw 0.1 0 0 0` | Raw UDP drops lost chunks (`Retransmissions: 0`), Receiver logs missing packets, `Status : OK`, `Integrity : MISMATCH`. |
| **T2** | `send sample.bin gbn 0 0 0 0` | Clean 3-way handshake & FIN teardown, `Retransmissions: 0`, `Status : OK`, `Integrity : MATCH`. |
| **T3** | `send sample.bin stop_and_wait 0.1 0 10 0` | Logs `[LOSS]`, `[TIMEOUT]`, `[RETRANSMIT]`, dynamic RTT/RTO updates, `Status : OK`, `Integrity : MATCH`. |
| **T4** | `send sample.bin stop_and_wait 0 0.1 10 0` | Logs `[CORRUPT]`, Receiver logs `[CKSUM_ERR]`, Sender logs `[TIMEOUT]` + `[RETRANSMIT]`, `Status : OK`, `Integrity : MATCH`. |
| **T5** | `send sample.bin gbn 0.05 0 20 0` | Window pipelining, retransmissions on loss, `Status : OK`, `Integrity : MATCH`. |
| **T6** | `send sample.bin gbn 0 0 10 0.1` | Channel `[REORDER]`, Receiver `[OUT_OF_ORDER]` + duplicate ACKs, `Status : OK`, `Integrity : MATCH`. |
| **T7** | `send sample.bin gbn 0.05 0 15 0` | Triggers `[FAST_RTX]` (`FastRtx > 0`), `Timeouts > 0`, `Status : OK`, `Integrity : MATCH`. |
| **T8** | `plot` (immediately after T7) | Saves `cwnd_plot.png` showing `SLOW_START`, `CONGESTION_AVOIDANCE`, `3-Dup ACK` Fast Retransmit, and `Timeout` resets to `1 MSS`. |
| **T9** | Stop Receiver, then `send sample.bin gbn 0 0 0 0` | 5 SYN timeout attempts -> `Status : CONNECTION_ERROR`, no crash. |
| **T10** | `send missing.bin gbn 0 0 0 0`, then `exit` | First returns `Status : INVALID_INPUT` without crash; second prints `Bye.` and exits cleanly. |
| **B1** | Receiver `--buffer 4096 --read-delay 25`, `send sample.bin gbn 0 0 10 0` | `[FLOW] Receiver advertised rwnd = 0`, `[FLOW] Sending Zero Window Probe...`, resumes when drained, `Integrity : MATCH`. |
| **B2** | `send sample.bin sr 0.05 0 20 0` | Selective ACKs (`FLAG_SR_ACK`), `ReorderBuffer`, `[RETRANSMIT] Only Seq #`, `Integrity : MATCH`. |
| **B3** | `compare_cc sample.bin 0.03 20` | Prints Reno & Tahoe completion time/goodput and saves `tahoe_vs_reno.png`. |
| **B4** | `dashboard on`, transfer, `dashboard off` | Non-blocking streaming metrics over stdin pipe, zero crash. |

Run the automated end-to-end acceptance suite:

```bash
.venv/bin/python3 tests/run_acceptance_tests.py
```

Full captured console logs are stored in [`test_results.txt`](test_results.txt).

---

## 8. Repository Structure

```text
mini-tcp-over-udp-/
├── mini_tcp/
│   ├── __init__.py
│   ├── protocol.py           # Constants, flag bitmasks, META/REPORT JSON codecs, format_result_block
│   ├── packet.py             # 17-byte !IIBIHH Packet pack/unpack & 16-bit Internet Checksum
│   ├── channel.py            # Non-blocking heapq UnreliableChannel (loss, corrupt, delay, reorder)
│   ├── rtt.py                # RFC 6298 + Karn's algorithm RTTEstimator
│   ├── congestion.py         # TCP Reno / Tahoe CongestionControl state machine
│   ├── plots.py              # Agg matplotlib plot_cwnd & plot_tahoe_vs_reno
│   ├── flow_control.py       # B1: thread-safe bounded ReceiveBuffer
│   ├── selective_repeat.py   # B2: Selective Repeat ReorderBuffer
│   ├── dashboard.py          # B4: non-blocking stdin-pipe DashboardController
│   └── dashboard_viewer.py   # B4: headless-safe live matplotlib viewer
├── tests/
│   ├── run_acceptance_tests.py
│   └── test_web_ui.py
├── generate_sample.py        # Generates deterministic 512,000-byte sample.bin
├── receiver.py               # Terminal 1 UDP Receiver
├── sender.py                 # Terminal 2 interactive UDP Sender
├── web_ui.py                 # Optional local Web UI control panel server
├── web_ui_frontend.html      # Local Web UI frontend
├── web_ui_preview.png        # Web UI preview screenshot
├── requirements.txt
├── test_results.txt          # Captured T1-T10 & B1-B4 verification output
├── cwnd_plot.png             # T8 congestion window sawtooth plot
└── tahoe_vs_reno.png         # B3 Reno vs Tahoe comparison plot
```

---

## 9. Team Contributions

This project was developed collaboratively by:

### محمد کریمی (Mohammad Karimi)
- **Project Setup:** Repository layout, `requirements.txt`, `generate_sample.py`, and `mini_tcp/__init__.py` exports.
- **Channel Simulator & Dynamic RTT:** Non-blocking `UnreliableChannel` (`mini_tcp/channel.py` with `heapq`, bounded reorder hold, post-checksum bit-flip, deterministic fault schedules) and `RTTEstimator` (`mini_tcp/rtt.py` with Karn's algorithm & exponential backoff).
- **Bonus Transport & Dashboard Modules:** `ReceiveBuffer` for `B1` (`mini_tcp/flow_control.py`), `ReorderBuffer` for `B2` (`mini_tcp/selective_repeat.py`), and non-blocking `DashboardController` / `dashboard_viewer.py` for `B4`.
- **Sender Application & Local Web UI:** Full `sender.py` REPL, input validation, 3-way handshake + META, `raw` / `stop_and_wait` / `gbn` / `sr` engines, ZWP probing, `TIME_WAIT` teardown, deterministic `compare_cc` (`B3`), and local Web UI (`web_ui.py`, `web_ui_frontend.html`, `tests/test_web_ui.py`).

### معصومه براتی (Masoumeh Barati)
- **Packet Framing & Protocol Core:** Protocol constants, 8 flag bitmasks, JSON `META`/`REPORT` codecs, `format_result_block()`, `compute_sha256()` (`mini_tcp/protocol.py`), and 17-byte `!IIBIHH` `Packet` + 16-bit Internet Checksum (`mini_tcp/packet.py`).
- **Congestion Control & Visualization:** `CongestionControl` (`mini_tcp/congestion.py`) supporting both TCP Reno (`FAST_RECOVERY`) and TCP Tahoe, and high-DPI Agg plots (`mini_tcp/plots.py`: `plot_cwnd`, `plot_tahoe_vs_reno`).
- **Receiver Application:** `receiver.py` (`SOCK_DGRAM` listener, `ReceiverConfig`, non-blocking `slow`/`buffer` stdin controls, sequential `recv_<basename>` saving, 0-byte support, `FLAG_ZWP` handling, `ReorderBuffer` SR ACKs, and `FLAG_REPORT` + `FLAG_FIN|FLAG_ACK`).
- **QA & Documentation:** Acceptance test suite verification (`T1`–`T10`, `B1`–`B4`), `test_results.txt`, `cwnd_plot.png`, `tahoe_vs_reno.png`, and `README.md`.
