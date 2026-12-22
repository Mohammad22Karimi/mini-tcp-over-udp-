"""Mini-TCP UDP Receiver (Terminal 1)."""

from __future__ import annotations

import argparse
import os
import random
import socket
import sys
import threading
import time
from typing import Dict, Optional, Tuple

from mini_tcp.channel import UnreliableChannel
from mini_tcp.flow_control import ReceiveBuffer
from mini_tcp.packet import Packet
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
    MSS,
    compute_sha256,
    decode_meta,
    encode_report,
)
from mini_tcp.selective_repeat import ReorderBuffer


class ReceiverConfig:
    """Thread-safe runtime configuration for receive buffer capacity and pacing."""

    def __init__(
        self,
        buffer_capacity: int = DEFAULT_RWND,
        read_delay_ms: float = 0.0,
        read_chunk_bytes: int = 4096,
    ) -> None:
        self._lock = threading.Lock()
        self.buffer_capacity = max(1, int(buffer_capacity))
        self.read_delay_ms = max(0.0, float(read_delay_ms))
        self.read_chunk_bytes = max(1, int(read_chunk_bytes))

    def snapshot(self) -> Tuple[int, float, int]:
        with self._lock:
            return self.buffer_capacity, self.read_delay_ms, self.read_chunk_bytes

    def set_slow(self, enabled: bool) -> Tuple[int, float]:
        with self._lock:
            if enabled:
                if self.read_delay_ms <= 0.0:
                    self.read_delay_ms = 50.0
            else:
                self.read_delay_ms = 0.0
            return self.buffer_capacity, self.read_delay_ms

    def set_buffer(self, capacity: int, read_delay_ms: float) -> Tuple[int, float]:
        with self._lock:
            self.buffer_capacity = max(1, int(capacity))
            self.read_delay_ms = max(0.0, float(read_delay_ms))
            return self.buffer_capacity, self.read_delay_ms


class ReceiverSession:
    """Holds per-connection state for a single sequential Mini-TCP file transfer."""

    def __init__(
        self,
        sock: socket.socket,
        addr: Tuple[str, int],
        isn: int,
        recv_isn: int,
        config: ReceiverConfig,
    ) -> None:
        self.sock = sock
        self.addr = addr
        self.isn = isn
        self.recv_isn = recv_isn
        self.config = config

        self.established = False
        self.meta_received = False
        self.fin_received = False
        self.fin_acked = False

        self.mode: str = "gbn"
        self.filename: str = ""
        self.out_path: str = ""
        self.file_size: int = 0
        self.delay_ms: float = 0.0
        self.total_chunks: int = 0

        self.expected_seq: int = 1
        self.raw_chunks: Dict[int, bytes] = {}
        self.recv_buf: Optional[ReceiveBuffer] = None
        self.reorder_buf: Optional[ReorderBuffer] = None
        self.out_file = None
        self.ack_channel: Optional[UnreliableChannel] = None

        self.report_payload: Optional[bytes] = None
        self.fin_ack_num: int = 0

    def _write_file_chunk(self, data: bytes) -> None:
        if self.out_file is not None and data:
            self.out_file.write(data)

    def current_rwnd(self) -> int:
        if self.recv_buf is not None:
            free = self.recv_buf.advertised_window()
            return 0 if free < MSS else free
        cap, _, _ = self.config.snapshot()
        return cap

    def current_expected_seq(self) -> int:
        if self.mode == "sr" and self.reorder_buf is not None:
            return self.reorder_buf.expected_seq
        return self.expected_seq

    def init_from_meta(self, meta: dict) -> None:
        self.established = True
        self.meta_received = True
        self.mode = meta["mode"]
        self.filename = os.path.basename(meta["filename"])
        self.out_path = f"recv_{self.filename}"
        self.file_size = int(meta["file_size"])
        self.delay_ms = max(0.0, float(meta["delay_ms"]))
        self.total_chunks = int(meta["total_chunks"])
        self.isn = int(meta["isn"])

        self.ack_channel = UnreliableChannel(
            sock=self.sock,
            loss=0.0,
            corrupt=0.0,
            delay_ms=self.delay_ms,
            reorder=0.0,
        )

        if self.mode == "raw":
            self.raw_chunks = {}
            return

        self.out_file = open(self.out_path, "wb")
        cap, rdelay, rchunk = self.config.snapshot()
        self.recv_buf = ReceiveBuffer(
            capacity=cap,
            read_delay_ms=rdelay,
            read_chunk_bytes=rchunk,
            write_callback=self._write_file_chunk,
        )
        self.recv_buf.start_reader()

        if self.mode == "sr":
            self.reorder_buf = ReorderBuffer(max_window_chunks=64, initial_seq=1)

    def send_control(self, pkt: Packet) -> None:
        raw = pkt.pack()
        if self.ack_channel is not None:
            self.ack_channel.send_packet(raw, self.addr, flags=pkt.flags)
        else:
            self.sock.sendto(raw, self.addr)

    def send_cumulative_ack(self, window: Optional[int] = None) -> None:
        rwnd = self.current_rwnd() if window is None else max(0, int(window))
        ack_pkt = Packet(
            seq_num=self.recv_isn + 1,
            ack_num=self.isn + self.current_expected_seq(),
            flags=FLAG_ACK,
            window=rwnd,
        )
        self.send_control(ack_pkt)

    def send_sr_ack(self, seq_num: int, window: Optional[int] = None) -> None:
        rwnd = self.current_rwnd() if window is None else max(0, int(window))
        ack_pkt = Packet(
            seq_num=self.recv_isn + 1,
            ack_num=seq_num,
            flags=FLAG_ACK | FLAG_SR_ACK,
            window=rwnd,
        )
        self.send_control(ack_pkt)

    def finalize_transfer(self, fin_seq_num: int) -> None:
        if self.fin_received:
            return
        self.fin_received = True
        self.fin_ack_num = fin_seq_num + 1

        if self.mode == "raw":
            with open(self.out_path, "wb") as f:
                for seq_k in sorted(self.raw_chunks):
                    f.write(self.raw_chunks[seq_k])
            bytes_received = os.path.getsize(self.out_path)
            received_chunks = len(self.raw_chunks)
            missing = max(0, self.total_chunks - received_chunks)
            if missing > 0:
                print(
                    f"Saved {self.out_path} ({bytes_received} bytes - missing {missing} packets).",
                    flush=True,
                )
            else:
                print(f"Saved {self.out_path} ({bytes_received} bytes).", flush=True)
        else:
            if self.recv_buf is not None:
                self.recv_buf.stop_and_flush()
            if self.out_file is not None:
                self.out_file.flush()
                self.out_file.close()
                self.out_file = None
            bytes_received = os.path.getsize(self.out_path)
            if self.mode == "sr" and self.reorder_buf is not None:
                received_chunks = self.reorder_buf.expected_seq - 1
            else:
                received_chunks = self.expected_seq - 1
            print(f"Saved {self.out_path} ({bytes_received} bytes).", flush=True)

        sha256 = compute_sha256(self.out_path)
        self.report_payload = encode_report(
            bytes_received=bytes_received,
            sha256=sha256,
            received_chunks=received_chunks,
            expected_chunks=self.total_chunks,
        )

    def send_fin_and_report(self) -> None:
        if self.report_payload is None:
            return
        report_pkt = Packet(
            seq_num=self.recv_isn + 2,
            ack_num=self.fin_ack_num,
            flags=FLAG_REPORT,
            window=self.current_rwnd(),
            payload=self.report_payload,
        )
        fin_pkt = Packet(
            seq_num=self.recv_isn + 3,
            ack_num=self.fin_ack_num,
            flags=FLAG_FIN | FLAG_ACK,
            window=self.current_rwnd(),
        )
        self.send_control(report_pkt)
        self.send_control(fin_pkt)

    def close(self) -> None:
        if self.recv_buf is not None:
            try:
                self.recv_buf.stop_and_flush()
            except Exception:
                pass
            self.recv_buf = None
        if self.out_file is not None:
            try:
                self.out_file.close()
            except Exception:
                pass
            self.out_file = None
        if self.ack_channel is not None:
            try:
                self.ack_channel.flush(timeout=0.5)
                self.ack_channel.close()
            except Exception:
                pass
            self.ack_channel = None


def _start_stdin_listener(
    config: ReceiverConfig,
    session_ref: list[Optional[ReceiverSession]],
    session_lock: threading.Lock,
    stop_event: threading.Event,
) -> None:
    """Listen for optional non-blocking interactive commands on stdin."""

    def _apply_to_active(cap: int, delay_ms: float) -> None:
        with session_lock:
            sess = session_ref[0]
            if sess is not None and sess.recv_buf is not None:
                sess.recv_buf.capacity = cap
                sess.recv_buf.read_delay_ms = delay_ms

    def _loop() -> None:
        while not stop_event.is_set():
            try:
                line = sys.stdin.readline()
            except (OSError, ValueError):
                return
            if line == "":
                return
            tokens = line.strip().split()
            if not tokens:
                continue
            cmd = tokens[0].lower()
            if cmd == "slow" and len(tokens) == 2 and tokens[1].lower() in ("on", "off"):
                enabled = tokens[1].lower() == "on"
                cap, delay_ms = config.set_slow(enabled)
                _apply_to_active(cap, delay_ms)
                print(
                    f"[FLOW_CFG] slow={'on' if enabled else 'off'} (buffer={cap} B, read_delay={delay_ms:.1f} ms)",
                    flush=True,
                )
            elif cmd == "buffer" and len(tokens) == 3:
                try:
                    new_cap = int(tokens[1])
                    new_delay = float(tokens[2])
                    if new_cap <= 0 or new_delay < 0:
                        raise ValueError("invalid bounds")
                except ValueError:
                    print("[FLOW_CFG] Usage: buffer <bytes> <read_delay_ms>", flush=True)
                    continue
                cap, delay_ms = config.set_buffer(new_cap, new_delay)
                _apply_to_active(cap, delay_ms)
                print(
                    f"[FLOW_CFG] buffer={cap} B, read_delay={delay_ms:.1f} ms",
                    flush=True,
                )

    t = threading.Thread(target=_loop, name="ReceiverStdin", daemon=True)
    t.start()


def run_receiver(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    buffer_capacity: int = DEFAULT_RWND,
    read_delay_ms: float = 0.0,
    read_chunk_bytes: int = 4096,
) -> None:
    """Bind UDP socket and serve sequential Mini-TCP file transfers forever."""
    config = ReceiverConfig(
        buffer_capacity=buffer_capacity,
        read_delay_ms=read_delay_ms,
        read_chunk_bytes=read_chunk_bytes,
    )

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    sock.settimeout(0.5)

    bound_port = sock.getsockname()[1]
    print(f"Mini-TCP Receiver ready on port {bound_port}.", flush=True)

    stop_event = threading.Event()
    session_lock = threading.Lock()
    session_ref: list[Optional[ReceiverSession]] = [None]
    _start_stdin_listener(config, session_ref, session_lock, stop_event)

    try:
        while True:
            try:
                raw, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue

            pkt, cksum_ok = Packet.unpack(raw)
            if pkt is None:
                print("[CKSUM_ERR] Corrupted packet -> packet discarded.", flush=True)
                continue

            with session_lock:
                session = session_ref[0]

            if not cksum_ok:
                if session is not None and session.meta_received and pkt.has_flag(FLAG_DATA):
                    rel_seq = pkt.seq_num - session.isn
                    print(
                        f"[CKSUM_ERR] Seq #{rel_seq} corrupted -> packet discarded.",
                        flush=True,
                    )
                else:
                    print(
                        f"[CKSUM_ERR] Seq #{pkt.seq_num} corrupted -> packet discarded.",
                        flush=True,
                    )
                continue

            # Handle SYN (new connection or duplicate SYN)
            if pkt.has_flag(FLAG_SYN) and not pkt.has_flag(FLAG_ACK):
                is_dup_syn = (
                    session is not None
                    and session.addr == addr
                    and session.isn == pkt.seq_num
                    and not session.fin_received
                )
                if is_dup_syn:
                    syn_ack = Packet(
                        seq_num=session.recv_isn,
                        ack_num=pkt.seq_num + 1,
                        flags=FLAG_SYN | FLAG_ACK,
                        window=session.current_rwnd(),
                    )
                    sock.sendto(syn_ack.pack(), addr)
                else:
                    if session is not None:
                        session.close()
                    recv_isn = random.randint(1, 0x0FFFFFFF)
                    new_session = ReceiverSession(
                        sock=sock,
                        addr=addr,
                        isn=pkt.seq_num,
                        recv_isn=recv_isn,
                        config=config,
                    )
                    with session_lock:
                        session_ref[0] = new_session
                    syn_ack = Packet(
                        seq_num=recv_isn,
                        ack_num=pkt.seq_num + 1,
                        flags=FLAG_SYN | FLAG_ACK,
                        window=new_session.current_rwnd(),
                    )
                    sock.sendto(syn_ack.pack(), addr)
                continue

            if session is None or addr != session.addr:
                continue

            # Handle META
            if pkt.has_flag(FLAG_META):
                try:
                    meta = decode_meta(pkt.payload)
                except ValueError:
                    continue
                if not session.meta_received:
                    session.init_from_meta(meta)
                ack_meta = Packet(
                    seq_num=session.recv_isn + 1,
                    ack_num=session.isn + 1,
                    flags=FLAG_ACK | FLAG_META,
                    window=session.current_rwnd(),
                )
                session.send_control(ack_meta)
                continue

            # Handle Zero Window Probe (B1): NEVER write payload to disk
            if pkt.has_flag(FLAG_ZWP):
                if session.meta_received:
                    session.send_cumulative_ack()
                continue

            # Handle FIN
            if pkt.has_flag(FLAG_FIN):
                if session.meta_received:
                    if not session.fin_received:
                        session.finalize_transfer(pkt.seq_num)
                    session.send_fin_and_report()
                continue

            # Handle pure ACK (handshake completion or final FIN-ACK)
            if pkt.has_flag(FLAG_ACK) and not pkt.has_flag(FLAG_DATA):
                if not session.established and pkt.ack_num == session.recv_isn + 1:
                    session.established = True
                elif session.fin_received:
                    session.fin_acked = True
                continue

            # Handle DATA
            if pkt.has_flag(FLAG_DATA):
                if not session.meta_received or session.fin_received:
                    continue

                rel_seq = pkt.seq_num - session.isn

                if session.mode == "raw":
                    if 1 <= rel_seq <= session.total_chunks:
                        if rel_seq not in session.raw_chunks:
                            session.raw_chunks[rel_seq] = pkt.payload
                    continue

                if session.mode in ("stop_and_wait", "gbn"):
                    if rel_seq == session.expected_seq:
                        assert session.recv_buf is not None
                        if session.recv_buf.write(pkt.payload):
                            session.expected_seq += 1
                            session.send_cumulative_ack()
                        else:
                            # Buffer full (B1 backpressure): drop and advertise rwnd=0
                            session.send_cumulative_ack(window=0)
                    elif rel_seq < session.expected_seq:
                        # Duplicate packet: resend cumulative ACK without rewriting
                        session.send_cumulative_ack()
                    else:
                        print(
                            f"[OUT_OF_ORDER] Expected Seq #{session.expected_seq}, got #{rel_seq} -> discarded, resent ACK #{session.expected_seq}.",
                            flush=True,
                        )
                        session.send_cumulative_ack()
                    continue

                if session.mode == "sr":
                    assert session.reorder_buf is not None
                    assert session.recv_buf is not None
                    expected = session.reorder_buf.expected_seq
                    max_win = session.reorder_buf.max_window_chunks

                    if rel_seq < 1 or rel_seq >= expected + max_win:
                        continue

                    if rel_seq < expected:
                        # Duplicate already delivered -> individual SR ACK
                        session.send_sr_ack(pkt.seq_num)
                        continue

                    if rel_seq == expected and not session.recv_buf.can_accept(len(pkt.payload)):
                        session.send_cumulative_ack(window=0)
                        continue

                    _, delivered = session.reorder_buf.insert(rel_seq, pkt.payload)
                    for _, chunk in delivered:
                        while not session.recv_buf.write(chunk):
                            time.sleep(0.005)
                    session.send_sr_ack(pkt.seq_num)
                    continue

    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        with session_lock:
            if session_ref[0] is not None:
                session_ref[0].close()
        sock.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini-TCP UDP Receiver")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Bind port (default: 9000)")
    parser.add_argument(
        "--buffer",
        type=int,
        default=DEFAULT_RWND,
        help="Receive buffer capacity in bytes (default: 64000)",
    )
    parser.add_argument(
        "--read-delay",
        type=float,
        default=0.0,
        help="Background reader drain delay in ms (default: 0.0)",
    )
    parser.add_argument(
        "--read-chunk",
        type=int,
        default=4096,
        help="Background reader drain chunk size in bytes (default: 4096)",
    )
    args = parser.parse_args()
    run_receiver(
        host=args.host,
        port=args.port,
        buffer_capacity=args.buffer,
        read_delay_ms=args.read_delay,
        read_chunk_bytes=args.read_chunk,
    )


if __name__ == "__main__":
    main()
