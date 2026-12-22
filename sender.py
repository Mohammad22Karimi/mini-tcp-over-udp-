"""Mini-TCP UDP Sender (Terminal 2)."""

from __future__ import annotations

import argparse
import math
import os
import random
import shlex
import socket
import time
from typing import Any, Dict, List, Optional, Tuple

from mini_tcp.channel import UnreliableChannel
from mini_tcp.congestion import CongestionControl
from mini_tcp.dashboard import DashboardController
from mini_tcp.packet import Packet
from mini_tcp.plots import plot_cwnd, plot_tahoe_vs_reno
from mini_tcp.protocol import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    DEFAULT_RWND,
    FLAG_ACK,
    FLAG_DATA,
    FLAG_FIN,
    FLAG_META,
    FLAG_REPORT,
    FLAG_SR_ACK,
    FLAG_SYN,
    FLAG_ZWP,
    INITIAL_RTO,
    MAX_CONTROL_RETRIES,
    MAX_SYN_RETRIES,
    MSS,
    VALID_MODES,
    compute_sha256,
    decode_report,
    encode_meta,
    format_result_block,
)
from mini_tcp.rtt import RTTEstimator


def _is_valid_prob(val: str) -> Optional[float]:
    try:
        num = float(val)
    except ValueError:
        return None
    if not math.isfinite(num) or num < 0.0 or num > 1.0:
        return None
    return num


def _is_valid_nonneg(val: str) -> Optional[float]:
    try:
        num = float(val)
    except ValueError:
        return None
    if not math.isfinite(num) or num < 0.0:
        return None
    return num


def _load_chunks(filepath: str) -> Tuple[List[bytes], int, str]:
    chunks: List[bytes] = []
    file_size = os.path.getsize(filepath)
    with open(filepath, "rb") as f:
        while True:
            data = f.read(MSS)
            if not data:
                break
            chunks.append(data)
    sha256 = compute_sha256(filepath)
    return chunks, file_size, sha256


def _print_invalid_input(
    mode: Optional[str] = None, file_label: Optional[str] = None
) -> None:
    print(
        format_result_block(
            mode=mode,
            status="INVALID_INPUT",
            file_label=file_label,
            packets_sent=None,
            retransmissions=None,
            fast_rtx=None,
            timeouts=None,
            completion_time=None,
            throughput=None,
            goodput=None,
            est_rtt_ms=None,
            rto_ms=None,
            integrity=None,
        ),
        flush=True,
    )


def _print_connection_error(mode: str, file_label: str) -> None:
    print(
        format_result_block(
            mode=mode,
            status="CONNECTION_ERROR",
            file_label=file_label,
            packets_sent=None,
            retransmissions=None,
            fast_rtx=None,
            timeouts=None,
            completion_time=None,
            throughput=None,
            goodput=None,
            est_rtt_ms=None,
            rto_ms=None,
            integrity=None,
        ),
        flush=True,
    )


def _handshake_and_meta(
    sock: socket.socket,
    server_addr: Tuple[str, int],
    mode: str,
    basename: str,
    file_size: int,
    delay_ms: float,
    total_chunks: int,
    algorithm: str,
    log_fn,
) -> Optional[Tuple[int, int, int]]:
    """Perform 3-way handshake and reliable META exchange.

    Returns ``(isn, recv_isn, rwnd)`` or ``None`` on connection timeout.
    """
    isn = random.randint(1, 0x0FFFFFFF)
    recv_isn: Optional[int] = None
    rwnd = DEFAULT_RWND

    syn_pkt = Packet(seq_num=isn, ack_num=0, flags=FLAG_SYN).pack()
    for attempt in range(1, MAX_SYN_RETRIES + 1):
        sock.sendto(syn_pkt, server_addr)
        deadline = time.monotonic() + INITIAL_RTO
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            sock.settimeout(remaining)
            try:
                raw, _ = sock.recvfrom(65535)
            except socket.timeout:
                break
            pkt, ok = Packet.unpack(raw)
            if (
                ok
                and pkt is not None
                and pkt.has_flag(FLAG_SYN)
                and pkt.has_flag(FLAG_ACK)
                and pkt.ack_num == isn + 1
            ):
                recv_isn = pkt.seq_num
                rwnd = pkt.window
                break
        if recv_isn is not None:
            break
        if attempt < MAX_SYN_RETRIES:
            log_fn(
                f"[CONN] Sending SYN (attempt {attempt}/{MAX_SYN_RETRIES})... TIMEOUT"
            )
        else:
            log_fn(
                f"[CONN] Sending SYN (attempt {attempt}/{MAX_SYN_RETRIES})... TIMEOUT -> Aborted."
            )
            return None

    assert recv_isn is not None
    ack_pkt = Packet(seq_num=isn + 1, ack_num=recv_isn + 1, flags=FLAG_ACK).pack()
    sock.sendto(ack_pkt, server_addr)
    log_fn("[CONN] SYN -> SYN-ACK -> ACK (ESTABLISHED)")

    meta_payload = encode_meta(
        mode=mode,
        filename=basename,
        file_size=file_size,
        delay_ms=delay_ms,
        total_chunks=total_chunks,
        isn=isn,
        algorithm=algorithm,
    )
    meta_pkt = Packet(
        seq_num=isn + 1,
        ack_num=recv_isn + 1,
        flags=FLAG_META,
        payload=meta_payload,
    ).pack()

    meta_acked = False
    meta_timeout = max(INITIAL_RTO, (delay_ms / 1000.0) * 2.0 + 0.25)
    for attempt in range(1, MAX_CONTROL_RETRIES + 1):
        sock.sendto(meta_pkt, server_addr)
        deadline = time.monotonic() + meta_timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            sock.settimeout(remaining)
            try:
                raw, _ = sock.recvfrom(65535)
            except socket.timeout:
                break
            pkt, ok = Packet.unpack(raw)
            if not ok or pkt is None:
                continue
            if pkt.has_flag(FLAG_META) and pkt.has_flag(FLAG_ACK) and pkt.ack_num == isn + 1:
                rwnd = pkt.window
                meta_acked = True
                break
            if pkt.has_flag(FLAG_SYN) and pkt.has_flag(FLAG_ACK) and pkt.ack_num == isn + 1:
                sock.sendto(ack_pkt, server_addr)
        if meta_acked:
            break

    if not meta_acked:
        log_fn("[CONN] META exchange timed out -> Aborted.")
        return None

    return isn, recv_isn, rwnd


def _teardown(
    sock: socket.socket,
    channel: UnreliableChannel,
    server_addr: Tuple[str, int],
    isn: int,
    total_chunks: int,
    rto: float,
    delay_ms: float,
    log_fn,
) -> Optional[Tuple[dict, float]]:
    """Send FIN, await FLAG_REPORT + FLAG_FIN|FLAG_ACK, send final ACK, and enter TIME_WAIT."""
    fin_seq = isn + total_chunks + 1
    fin_raw = Packet(seq_num=fin_seq, ack_num=0, flags=FLAG_FIN).pack()

    report_dict: Optional[dict] = None
    report_time: Optional[float] = None
    fin_ack_pkt: Optional[Packet] = None

    ctrl_timeout = max(INITIAL_RTO, rto, (delay_ms / 1000.0) * 2.0 + 0.25)
    for _ in range(MAX_CONTROL_RETRIES):
        channel.send_packet(fin_raw, server_addr, flags=FLAG_FIN)
        deadline = time.monotonic() + ctrl_timeout
        while True:
            if report_dict is not None and fin_ack_pkt is not None:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            sock.settimeout(remaining)
            try:
                raw, _ = sock.recvfrom(65535)
            except socket.timeout:
                break
            pkt, ok = Packet.unpack(raw)
            if not ok or pkt is None:
                continue
            if pkt.has_flag(FLAG_REPORT) and report_dict is None:
                try:
                    report_dict = decode_report(pkt.payload)
                    report_time = time.monotonic()
                except ValueError:
                    pass
            elif pkt.has_flag(FLAG_FIN) and pkt.has_flag(FLAG_ACK):
                fin_ack_pkt = pkt
        if report_dict is not None and fin_ack_pkt is not None:
            break

    if report_dict is None or fin_ack_pkt is None or report_time is None:
        return None

    final_ack = Packet(
        seq_num=fin_seq + 1,
        ack_num=fin_ack_pkt.seq_num + 1,
        flags=FLAG_ACK,
    ).pack()
    channel.send_packet(final_ack, server_addr, flags=FLAG_ACK)
    channel.flush(timeout=1.0)

    time_wait = min(0.25, max(0.05, 2.0 * rto))
    tw_end = time.monotonic() + time_wait
    while True:
        remaining = tw_end - time.monotonic()
        if remaining <= 0.0:
            break
        sock.settimeout(remaining)
        try:
            raw, _ = sock.recvfrom(65535)
        except socket.timeout:
            break
        pkt, ok = Packet.unpack(raw)
        if ok and pkt is not None and pkt.has_flag(FLAG_FIN):
            dup_ack = Packet(
                seq_num=fin_seq + 1,
                ack_num=pkt.seq_num + 1,
                flags=FLAG_ACK,
            ).pack()
            sock.sendto(dup_ack, server_addr)

    log_fn("[CONN] FIN -> ACK -> FIN -> ACK (TIME_WAIT -> CLOSED)")
    return report_dict, report_time


def _effective_window_packets(
    cc: CongestionControl, rwnd: int, next_chunk_len: int
) -> int:
    win = cc.window_packets(rwnd)
    if win == 0 and rwnd >= next_chunk_len and cc.cwnd >= cc.mss:
        return 1
    return win


def _run_transfer(
    filepath: str,
    mode: str,
    loss: float,
    corrupt: float,
    delay_ms: float,
    reorder: float,
    server_addr: Tuple[str, int],
    algorithm: str = "reno",
    fault_schedule: Optional[Any] = None,
    seed: Optional[int] = None,
    dashboard: Optional[DashboardController] = None,
    print_result: bool = True,
    verbose: bool = True,
) -> Dict[str, Any]:
    """Execute one complete Mini-TCP file transfer and return summary metrics/history."""
    def log_fn(msg: str) -> None:
        if verbose:
            print(msg, flush=True)

    chunks, file_size, local_sha256 = _load_chunks(filepath)
    total_chunks = len(chunks)
    basename = os.path.basename(filepath)
    file_label = f"{basename} ({file_size} bytes)"

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", 0))
    channel: Optional[UnreliableChannel] = None

    try:
        hs = _handshake_and_meta(
            sock=sock,
            server_addr=server_addr,
            mode=mode,
            basename=basename,
            file_size=file_size,
            delay_ms=delay_ms,
            total_chunks=total_chunks,
            algorithm=algorithm,
            log_fn=log_fn,
        )
        if hs is None:
            if print_result:
                _print_connection_error(mode, file_label)
            return {"status": "CONNECTION_ERROR", "history": []}

        isn, _, rwnd = hs
        channel = UnreliableChannel(
            sock=sock,
            loss=loss,
            corrupt=corrupt,
            delay_ms=delay_ms,
            reorder=reorder,
            seed=seed,
            fault_schedule=fault_schedule,
            raw_mode=(mode == "raw"),
            log_fn=log_fn if verbose else None,
        )

        packets_sent = 0
        retransmissions = 0
        fast_rtx = 0
        timeouts = 0
        total_bytes_sent = 0
        rtt = RTTEstimator()
        cc: Optional[CongestionControl] = None

        transfer_start = time.monotonic()

        if total_chunks > 0:
            if mode == "raw":
                for seq in range(1, total_chunks + 1):
                    payload = chunks[seq - 1]
                    pkt = Packet(
                        seq_num=isn + seq,
                        ack_num=0,
                        flags=FLAG_DATA,
                        payload=payload,
                    )
                    channel.send_packet(
                        pkt.pack(),
                        server_addr,
                        flags=FLAG_DATA,
                        rel_seq=seq,
                        attempt=1,
                    )
                    packets_sent += 1
                    total_bytes_sent += len(payload)
                channel.flush(timeout=max(2.0, delay_ms / 1000.0 + 2.0))
                time.sleep(max(0.05, delay_ms / 1000.0 + 0.05))

            elif mode == "stop_and_wait":
                for seq in range(1, total_chunks + 1):
                    payload = chunks[seq - 1]
                    attempt = 0
                    retransmitted = False
                    acked = False

                    while not acked:
                        if rwnd < len(payload):
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> pausing data transmission"
                            )
                            while rwnd < len(payload):
                                zwp = Packet(
                                    seq_num=isn + seq, ack_num=0, flags=FLAG_ZWP
                                ).pack()
                                channel.send_packet(zwp, server_addr, flags=FLAG_ZWP)
                                log_fn("[FLOW] Sending Zero Window Probe...")
                                zwp_deadline = time.monotonic() + max(0.05, min(0.2, rtt.rto))
                                while time.monotonic() < zwp_deadline:
                                    rem = zwp_deadline - time.monotonic()
                                    if rem <= 0.0:
                                        break
                                    sock.settimeout(rem)
                                    try:
                                        raw, _ = sock.recvfrom(65535)
                                    except socket.timeout:
                                        break
                                    ack_pkt, ok = Packet.unpack(raw)
                                    if ok and ack_pkt is not None and ack_pkt.has_flag(FLAG_ACK):
                                        rwnd = ack_pkt.window
                                        if rwnd >= len(payload):
                                            break
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> resuming transmission"
                            )

                        attempt += 1
                        send_time = time.monotonic()
                        pkt = Packet(
                            seq_num=isn + seq,
                            ack_num=0,
                            flags=FLAG_DATA,
                            payload=payload,
                        )
                        channel.send_packet(
                            pkt.pack(),
                            server_addr,
                            flags=FLAG_DATA,
                            rel_seq=seq,
                            attempt=attempt,
                        )
                        packets_sent += 1
                        total_bytes_sent += len(payload)

                        deadline = send_time + rtt.rto
                        while True:
                            rem = deadline - time.monotonic()
                            if rem <= 0.0:
                                break
                            sock.settimeout(rem)
                            try:
                                raw, _ = sock.recvfrom(65535)
                            except socket.timeout:
                                break
                            ack_pkt, ok = Packet.unpack(raw)
                            if not ok or ack_pkt is None or not ack_pkt.has_flag(FLAG_ACK):
                                continue
                            rwnd = ack_pkt.window
                            ack_rel = ack_pkt.ack_num - isn
                            if ack_rel > seq:
                                rtt.update(
                                    time.monotonic() - send_time,
                                    retransmitted=retransmitted,
                                )
                                log_fn(f"[ACK] Seq #{seq} confirmed")
                                acked = True
                                break
                            if rwnd == 0:
                                break

                        if not acked:
                            timeouts += 1
                            retransmissions += 1
                            retransmitted = True
                            cur_rto_ms = rtt.rto_ms
                            rtt.backoff()
                            log_fn(
                                f"[TIMEOUT] Seq #{seq} (RTO = {cur_rto_ms:.1f} ms) -> [RETRANSMIT] Seq #{seq}"
                            )

            elif mode == "gbn":
                cc = CongestionControl(algorithm=algorithm, mss=MSS)
                send_base = 1
                next_seq = 1
                attempts: Dict[int, int] = {}
                send_times: Dict[int, float] = {}
                retransmitted_set: set[int] = set()
                timer_start: Optional[float] = None
                dup_ack_count = 0
                last_dup_ack = 0
                zwp_paused = False
                last_zwp_time = 0.0
                zwp_interval = 0.05
                bytes_acked = 0
                last_dash_push = 0.0

                def _push_dash(force: bool = False) -> None:
                    nonlocal last_dash_push
                    if dashboard is None or not dashboard.enabled:
                        return
                    now_t = time.monotonic()
                    if not force and (now_t - last_dash_push) < 0.05:
                        return
                    elapsed = max(1e-6, now_t - transfer_start)
                    tp_kibs = (bytes_acked / 1024.0) / elapsed
                    dashboard.update(
                        {
                            "time": elapsed,
                            "cwnd_mss": cc.cwnd_mss,
                            "ssthresh_mss": cc.ssthresh_mss,
                            "throughput_kibs": tp_kibs,
                            "state": cc.state,
                            "rwnd_bytes": rwnd,
                            "rtt_ms": rtt.est_rtt_ms if rtt.est_rtt_ms is not None else rtt.rto_ms,
                        }
                    )
                    last_dash_push = now_t

                _push_dash(force=True)

                while send_base <= total_chunks:
                    ref_seq = next_seq if next_seq <= total_chunks else send_base
                    ref_len = len(chunks[ref_seq - 1])
                    win_pkts = _effective_window_packets(cc, rwnd, ref_len)

                    if win_pkts == 0:
                        if not zwp_paused:
                            zwp_paused = True
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> pausing data transmission"
                            )
                        now_t = time.monotonic()
                        if now_t - last_zwp_time >= zwp_interval:
                            zwp = Packet(
                                seq_num=isn + send_base, ack_num=0, flags=FLAG_ZWP
                            ).pack()
                            channel.send_packet(zwp, server_addr, flags=FLAG_ZWP)
                            log_fn("[FLOW] Sending Zero Window Probe...")
                            last_zwp_time = now_t
                    else:
                        if zwp_paused:
                            zwp_paused = False
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> resuming transmission"
                            )
                        while next_seq <= total_chunks and next_seq < send_base + win_pkts:
                            payload = chunks[next_seq - 1]
                            attempts[next_seq] = attempts.get(next_seq, 0) + 1
                            pkt = Packet(
                                seq_num=isn + next_seq,
                                ack_num=0,
                                flags=FLAG_DATA,
                                payload=payload,
                            )
                            channel.send_packet(
                                pkt.pack(),
                                server_addr,
                                flags=FLAG_DATA,
                                rel_seq=next_seq,
                                attempt=attempts[next_seq],
                            )
                            now_t = time.monotonic()
                            send_times[next_seq] = now_t
                            packets_sent += 1
                            total_bytes_sent += len(payload)
                            if timer_start is None:
                                timer_start = now_t
                            next_seq += 1

                    now_t = time.monotonic()
                    wait_candidates = [0.05]
                    if zwp_paused:
                        wait_candidates.append(max(0.001, last_zwp_time + zwp_interval - now_t))
                    elif timer_start is not None:
                        wait_candidates.append(max(0.001, timer_start + rtt.rto - now_t))
                    sock.settimeout(max(0.001, min(wait_candidates)))

                    received_any = False
                    while True:
                        try:
                            raw, _ = sock.recvfrom(65535)
                        except (socket.timeout, BlockingIOError):
                            break
                        received_any = True
                        sock.settimeout(0.0)
                        ack_pkt, ok = Packet.unpack(raw)
                        if not ok or ack_pkt is None or not ack_pkt.has_flag(FLAG_ACK):
                            continue

                        rwnd = ack_pkt.window
                        ack_rel = ack_pkt.ack_num - isn
                        now_ack = time.monotonic()

                        if ack_rel > send_base:
                            acked_last = min(ack_rel - 1, total_chunks)
                            if acked_last in send_times and acked_last not in retransmitted_set:
                                rtt.update(now_ack - send_times[acked_last], retransmitted=False)
                            for s in range(send_base, acked_last + 1):
                                bytes_acked += len(chunks[s - 1])
                            cc.on_new_ack(t=now_ack - transfer_start)
                            send_base = ack_rel
                            dup_ack_count = 0
                            last_dup_ack = 0
                            if send_base < next_seq:
                                timer_start = now_ack
                            else:
                                timer_start = None
                            if zwp_paused and (
                                send_base > total_chunks
                                or rwnd >= len(chunks[send_base - 1])
                            ):
                                zwp_paused = False
                                log_fn(
                                    f"[FLOW] Receiver advertised rwnd = {rwnd} -> resuming transmission"
                                )
                            _push_dash()
                        elif ack_rel == send_base:
                            if zwp_paused and (
                                send_base > total_chunks
                                or rwnd >= len(chunks[send_base - 1])
                            ):
                                zwp_paused = False
                                log_fn(
                                    f"[FLOW] Receiver advertised rwnd = {rwnd} -> resuming transmission"
                                )
                            elif send_base < next_seq and rwnd > 0:
                                if last_dup_ack == ack_rel:
                                    dup_ack_count += 1
                                else:
                                    last_dup_ack = ack_rel
                                    dup_ack_count = 1
                                if dup_ack_count == 3:
                                    cc.on_dup_ack(3, t=now_ack - transfer_start)
                                    fast_rtx += 1
                                    retransmissions += 1
                                    retransmitted_set.add(send_base)
                                    attempts[send_base] = attempts.get(send_base, 0) + 1
                                    payload = chunks[send_base - 1]
                                    pkt = Packet(
                                        seq_num=isn + send_base,
                                        ack_num=0,
                                        flags=FLAG_DATA,
                                        payload=payload,
                                    )
                                    channel.send_packet(
                                        pkt.pack(),
                                        server_addr,
                                        flags=FLAG_DATA,
                                        rel_seq=send_base,
                                        attempt=attempts[send_base],
                                    )
                                    send_times[send_base] = time.monotonic()
                                    packets_sent += 1
                                    total_bytes_sent += len(payload)
                                    if algorithm == "reno":
                                        log_fn(
                                            f"[FAST_RTX] 3 dup ACKs for Seq #{send_base} -> [RETRANSMIT] Seq #{send_base} (ssthresh=cwnd/2, cwnd=ssthresh+3)"
                                        )
                                    else:
                                        log_fn(
                                            f"[FAST_RTX] 3 dup ACKs for Seq #{send_base} -> [RETRANSMIT] Seq #{send_base} (Tahoe: ssthresh=cwnd/2, cwnd=1 MSS)"
                                        )
                                    _push_dash(force=True)
                                elif dup_ack_count > 3:
                                    cc.on_dup_ack(dup_ack_count, t=now_ack - transfer_start)
                                    _push_dash()

                        if send_base > total_chunks:
                            break

                    if send_base > total_chunks:
                        break

                    now_t = time.monotonic()
                    if (
                        not zwp_paused
                        and timer_start is not None
                        and (now_t - timer_start) >= rtt.rto
                        and send_base < next_seq
                    ):
                        timeouts += 1
                        cc.on_timeout(t=now_t - transfer_start)
                        rtt.backoff()
                        end_seq = min(total_chunks, next_seq - 1)
                        log_fn(
                            f"[TIMEOUT] Seq #{send_base} -> [RETRANSMIT] Window Seq #{send_base}..#{end_seq} (cwnd reset to 1 MSS)"
                        )
                        for seq in range(send_base, end_seq + 1):
                            payload = chunks[seq - 1]
                            retransmissions += 1
                            retransmitted_set.add(seq)
                            attempts[seq] = attempts.get(seq, 0) + 1
                            pkt = Packet(
                                seq_num=isn + seq,
                                ack_num=0,
                                flags=FLAG_DATA,
                                payload=payload,
                            )
                            channel.send_packet(
                                pkt.pack(),
                                server_addr,
                                flags=FLAG_DATA,
                                rel_seq=seq,
                                attempt=attempts[seq],
                            )
                            send_times[seq] = time.monotonic()
                            packets_sent += 1
                            total_bytes_sent += len(payload)
                        timer_start = time.monotonic()
                        dup_ack_count = 0
                        _push_dash(force=True)
                    elif not received_any:
                        _push_dash()

                _push_dash(force=True)

            elif mode == "sr":
                cc = CongestionControl(algorithm=algorithm, mss=MSS)
                send_base = 1
                next_seq = 1
                sr_max_win = 64
                acked_set: set[int] = set()
                # rel_seq -> (send_time, attempt, retransmitted)
                in_flight: Dict[int, Tuple[float, int, bool]] = {}
                zwp_paused = False
                last_zwp_time = 0.0
                zwp_interval = 0.05
                bytes_acked = 0
                last_dash_push = 0.0

                def _push_sr_dash(force: bool = False) -> None:
                    nonlocal last_dash_push
                    if dashboard is None or not dashboard.enabled:
                        return
                    now_t = time.monotonic()
                    if not force and (now_t - last_dash_push) < 0.05:
                        return
                    elapsed = max(1e-6, now_t - transfer_start)
                    tp_kibs = (bytes_acked / 1024.0) / elapsed
                    dashboard.update(
                        {
                            "time": elapsed,
                            "cwnd_mss": cc.cwnd_mss,
                            "ssthresh_mss": cc.ssthresh_mss,
                            "throughput_kibs": tp_kibs,
                            "state": cc.state,
                            "rwnd_bytes": rwnd,
                            "rtt_ms": rtt.est_rtt_ms if rtt.est_rtt_ms is not None else rtt.rto_ms,
                        }
                    )
                    last_dash_push = now_t

                _push_sr_dash(force=True)

                while send_base <= total_chunks:
                    ref_seq = next_seq if next_seq <= total_chunks else send_base
                    ref_len = len(chunks[ref_seq - 1])
                    win_pkts = min(sr_max_win, _effective_window_packets(cc, rwnd, ref_len))

                    if win_pkts == 0:
                        if not zwp_paused:
                            zwp_paused = True
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> pausing data transmission"
                            )
                        now_t = time.monotonic()
                        if now_t - last_zwp_time >= zwp_interval:
                            zwp = Packet(
                                seq_num=isn + send_base, ack_num=0, flags=FLAG_ZWP
                            ).pack()
                            channel.send_packet(zwp, server_addr, flags=FLAG_ZWP)
                            log_fn("[FLOW] Sending Zero Window Probe...")
                            last_zwp_time = now_t
                    else:
                        if zwp_paused:
                            zwp_paused = False
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> resuming transmission"
                            )
                        while (
                            next_seq <= total_chunks
                            and next_seq < send_base + win_pkts
                            and (next_seq - send_base) < sr_max_win
                        ):
                            payload = chunks[next_seq - 1]
                            pkt = Packet(
                                seq_num=isn + next_seq,
                                ack_num=0,
                                flags=FLAG_DATA,
                                payload=payload,
                            )
                            channel.send_packet(
                                pkt.pack(),
                                server_addr,
                                flags=FLAG_DATA,
                                rel_seq=next_seq,
                                attempt=1,
                            )
                            in_flight[next_seq] = (time.monotonic(), 1, False)
                            packets_sent += 1
                            total_bytes_sent += len(payload)
                            next_seq += 1

                    now_t = time.monotonic()
                    wait_candidates = [0.05]
                    if zwp_paused:
                        wait_candidates.append(max(0.001, last_zwp_time + zwp_interval - now_t))
                    elif in_flight:
                        earliest = min(st + rtt.rto for (st, _, _) in in_flight.values())
                        wait_candidates.append(max(0.001, earliest - now_t))
                    sock.settimeout(max(0.001, min(wait_candidates)))

                    while True:
                        try:
                            raw, _ = sock.recvfrom(65535)
                        except (socket.timeout, BlockingIOError):
                            break
                        sock.settimeout(0.0)
                        ack_pkt, ok = Packet.unpack(raw)
                        if not ok or ack_pkt is None or not ack_pkt.has_flag(FLAG_ACK):
                            continue

                        rwnd = ack_pkt.window
                        now_ack = time.monotonic()

                        if ack_pkt.has_flag(FLAG_SR_ACK):
                            acked_seq = ack_pkt.ack_num - isn
                            if (
                                send_base <= acked_seq < next_seq
                                and acked_seq not in acked_set
                            ):
                                acked_set.add(acked_seq)
                                info = in_flight.pop(acked_seq, None)
                                if info is not None:
                                    st, _, was_rtx = info
                                    if not was_rtx:
                                        rtt.update(now_ack - st, retransmitted=False)
                                bytes_acked += len(chunks[acked_seq - 1])
                                cc.on_new_ack(t=now_ack - transfer_start)
                                while send_base in acked_set:
                                    acked_set.remove(send_base)
                                    send_base += 1
                                _push_sr_dash()

                        if zwp_paused and (
                            send_base > total_chunks
                            or rwnd >= len(chunks[send_base - 1])
                        ):
                            zwp_paused = False
                            log_fn(
                                f"[FLOW] Receiver advertised rwnd = {rwnd} -> resuming transmission"
                            )

                        if send_base > total_chunks:
                            break

                    if send_base > total_chunks:
                        break

                    if not zwp_paused and in_flight:
                        now_t = time.monotonic()
                        cur_rto = rtt.rto
                        expired = [
                            seq
                            for seq in sorted(in_flight)
                            if (now_t - in_flight[seq][0]) >= cur_rto
                        ]
                        if expired:
                            cc.on_timeout(t=now_t - transfer_start)
                            rtt.backoff()
                            for seq in expired:
                                timeouts += 1
                                retransmissions += 1
                                _, prev_attempt, _ = in_flight[seq]
                                new_attempt = prev_attempt + 1
                                log_fn(
                                    f"[TIMEOUT] Seq #{seq} -> [RETRANSMIT] Only Seq #{seq}"
                                )
                                payload = chunks[seq - 1]
                                pkt = Packet(
                                    seq_num=isn + seq,
                                    ack_num=0,
                                    flags=FLAG_DATA,
                                    payload=payload,
                                )
                                channel.send_packet(
                                    pkt.pack(),
                                    server_addr,
                                    flags=FLAG_DATA,
                                    rel_seq=seq,
                                    attempt=new_attempt,
                                )
                                in_flight[seq] = (time.monotonic(), new_attempt, True)
                                packets_sent += 1
                                total_bytes_sent += len(payload)
                            _push_sr_dash(force=True)
                    else:
                        _push_sr_dash()

                _push_sr_dash(force=True)

        teardown_res = _teardown(
            sock=sock,
            channel=channel,
            server_addr=server_addr,
            isn=isn,
            total_chunks=total_chunks,
            rto=rtt.rto,
            delay_ms=delay_ms,
            log_fn=log_fn,
        )
        if teardown_res is None:
            if print_result:
                _print_connection_error(mode, file_label)
            return {
                "status": "CONNECTION_ERROR",
                "history": cc.history if cc is not None else [],
            }

        report, transfer_end = teardown_res
        completion_time = max(1e-6, transfer_end - transfer_start)
        throughput = (total_bytes_sent / 1024.0) / completion_time
        goodput = (report["bytes_received"] / 1024.0) / completion_time

        if mode == "raw":
            est_rtt_ms: Optional[float] = None
            rto_ms: Optional[float] = None
        else:
            est_rtt_ms = rtt.est_rtt_ms
            rto_ms = rtt.rto_ms

        status = "OK"
        if report["bytes_received"] == file_size and report["sha256"] == local_sha256:
            integrity = "MATCH"
        else:
            integrity = "MISMATCH"

        if print_result:
            print(
                format_result_block(
                    mode=mode,
                    status=status,
                    file_label=file_label,
                    packets_sent=packets_sent,
                    retransmissions=retransmissions,
                    fast_rtx=fast_rtx,
                    timeouts=timeouts,
                    completion_time=completion_time,
                    throughput=throughput,
                    goodput=goodput,
                    est_rtt_ms=est_rtt_ms,
                    rto_ms=rto_ms,
                    integrity=integrity,
                ),
                flush=True,
            )

        return {
            "status": status,
            "completion_time": completion_time,
            "throughput": throughput,
            "goodput": goodput,
            "packets_sent": packets_sent,
            "retransmissions": retransmissions,
            "fast_rtx": fast_rtx,
            "timeouts": timeouts,
            "history": cc.history if cc is not None else [],
        }

    finally:
        if channel is not None:
            channel.close()
        sock.close()


def _build_deterministic_fault_schedule(
    total_chunks: int, loss: float, seed: int = 2025
) -> Dict[Tuple[int, int], str]:
    """Create a deterministic drop schedule over (rel_seq, attempt) for fair Reno vs Tahoe."""
    if loss <= 0.0 or total_chunks <= 0:
        return {}
    rng = random.Random(seed)
    sched: Dict[Tuple[int, int], str] = {}
    for seq in range(1, total_chunks + 1):
        # Allow drops on attempts 1..2 so retransmissions eventually succeed
        for attempt in (1, 2):
            if rng.random() < loss:
                sched[(seq, attempt)] = "drop"
    return sched


def _handle_send(
    tokens: List[str],
    server_addr: Tuple[str, int],
    dashboard: DashboardController,
) -> Optional[List[Dict[str, Any]]]:
    if len(tokens) != 7:
        _print_invalid_input()
        return None

    _, filepath, mode_raw, loss_s, corrupt_s, delay_s, reorder_s = tokens
    mode = mode_raw.lower()
    if mode not in VALID_MODES:
        _print_invalid_input()
        return None

    loss = _is_valid_prob(loss_s)
    corrupt = _is_valid_prob(corrupt_s)
    delay_ms = _is_valid_nonneg(delay_s)
    reorder = _is_valid_prob(reorder_s)
    if loss is None or corrupt is None or delay_ms is None or reorder is None:
        _print_invalid_input(mode=mode)
        return None

    if not os.path.isfile(filepath):
        _print_invalid_input(mode=mode)
        return None
    try:
        with open(filepath, "rb") as f:
            f.read(1)
    except OSError:
        _print_invalid_input(mode=mode)
        return None

    result = _run_transfer(
        filepath=filepath,
        mode=mode,
        loss=loss,
        corrupt=corrupt,
        delay_ms=delay_ms,
        reorder=reorder,
        server_addr=server_addr,
        algorithm="reno",
        dashboard=dashboard,
        print_result=True,
        verbose=True,
    )
    if mode in ("gbn", "sr") and result.get("history"):
        return result["history"]
    return None


def _handle_compare_cc(
    tokens: List[str],
    server_addr: Tuple[str, int],
    dashboard: DashboardController,
) -> Optional[List[Dict[str, Any]]]:
    if len(tokens) != 4:
        _print_invalid_input(mode="gbn")
        return None

    _, filepath, loss_s, delay_s = tokens
    loss = _is_valid_prob(loss_s)
    delay_ms = _is_valid_nonneg(delay_s)
    if loss is None or delay_ms is None or not os.path.isfile(filepath):
        _print_invalid_input(mode="gbn")
        return None
    try:
        with open(filepath, "rb") as f:
            f.read(1)
    except OSError:
        _print_invalid_input(mode="gbn")
        return None

    file_size = os.path.getsize(filepath)
    total_chunks = 0 if file_size <= 0 else (file_size + MSS - 1) // MSS
    fault_schedule = _build_deterministic_fault_schedule(total_chunks, loss, seed=2025)

    reno_res = _run_transfer(
        filepath=filepath,
        mode="gbn",
        loss=0.0,
        corrupt=0.0,
        delay_ms=delay_ms,
        reorder=0.0,
        server_addr=server_addr,
        algorithm="reno",
        fault_schedule=fault_schedule,
        dashboard=dashboard,
        print_result=False,
        verbose=True,
    )
    if reno_res.get("status") == "CONNECTION_ERROR":
        _print_connection_error("gbn", f"{os.path.basename(filepath)} ({file_size} bytes)")
        return None

    tahoe_res = _run_transfer(
        filepath=filepath,
        mode="gbn",
        loss=0.0,
        corrupt=0.0,
        delay_ms=delay_ms,
        reorder=0.0,
        server_addr=server_addr,
        algorithm="tahoe",
        fault_schedule=fault_schedule,
        dashboard=dashboard,
        print_result=False,
        verbose=True,
    )
    if tahoe_res.get("status") == "CONNECTION_ERROR":
        _print_connection_error("gbn", f"{os.path.basename(filepath)} ({file_size} bytes)")
        return None

    r_time = reno_res["completion_time"]
    r_gp = reno_res["goodput"]
    t_time = tahoe_res["completion_time"]
    t_gp = tahoe_res["goodput"]

    print(f"Reno  -> Completion Time: {r_time:.2f} s | Goodput: {r_gp:.2f} KiB/s", flush=True)
    print(f"Tahoe -> Completion Time: {t_time:.2f} s | Goodput: {t_gp:.2f} KiB/s", flush=True)

    reno_stats = {
        "completion_time": r_time,
        "throughput_kibs": reno_res["throughput"],
        "goodput": r_gp,
        "retransmissions": reno_res["retransmissions"],
        "fast_rtx": reno_res["fast_rtx"],
        "timeouts": reno_res["timeouts"],
        "packets_sent": reno_res["packets_sent"],
    }
    tahoe_stats = {
        "completion_time": t_time,
        "throughput_kibs": tahoe_res["throughput"],
        "goodput": t_gp,
        "retransmissions": tahoe_res["retransmissions"],
        "fast_rtx": tahoe_res["fast_rtx"],
        "timeouts": tahoe_res["timeouts"],
        "packets_sent": tahoe_res["packets_sent"],
    }
    plot_tahoe_vs_reno(
        reno_history=reno_res["history"],
        tahoe_history=tahoe_res["history"],
        reno_stats=reno_stats,
        tahoe_stats=tahoe_stats,
        output_path="tahoe_vs_reno.png",
    )
    print("Comparison chart saved to tahoe_vs_reno.png", flush=True)
    return reno_res.get("history") or None


def run_sender(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> None:
    """Interactive REPL for the Mini-TCP UDP Sender."""
    server_addr = (host, port)
    dashboard = DashboardController(enabled=False)
    last_history: Optional[List[Dict[str, Any]]] = None

    print("Mini-TCP Sender ready.", flush=True)

    try:
        while True:
            try:
                line = input("Enter command: ")
            except EOFError:
                print("Bye.", flush=True)
                break

            stripped = line.strip()
            if not stripped:
                continue

            try:
                tokens = shlex.split(stripped)
            except ValueError:
                tokens = stripped.split()

            if not tokens:
                continue

            cmd = tokens[0].lower()

            if cmd in ("exit", "quit"):
                print("Bye.", flush=True)
                break

            elif cmd == "send":
                hist = _handle_send(tokens, server_addr, dashboard)
                if hist:
                    last_history = hist

            elif cmd == "plot":
                if not last_history:
                    print(
                        "No congestion control history available. Run a gbn or sr transfer first.",
                        flush=True,
                    )
                else:
                    plot_cwnd(last_history, "cwnd_plot.png")
                    print("Congestion control chart saved to cwnd_plot.png", flush=True)

            elif cmd == "compare_cc":
                hist = _handle_compare_cc(tokens, server_addr, dashboard)
                if hist:
                    last_history = hist

            elif cmd == "dashboard" and len(tokens) == 2:
                arg = tokens[1].lower()
                if arg == "on":
                    dashboard.enable()
                    print("Real-time dashboard enabled.", flush=True)
                elif arg == "off":
                    dashboard.disable()
                    print("Real-time dashboard disabled.", flush=True)
                else:
                    _print_invalid_input()

            else:
                _print_invalid_input()

    except KeyboardInterrupt:
        print("\nBye.", flush=True)
    finally:
        dashboard.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini-TCP UDP Sender")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Receiver host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Receiver port (default: 9000)")
    args = parser.parse_args()
    run_sender(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
