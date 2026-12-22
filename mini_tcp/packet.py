"""Mini-TCP binary packet framing and 16-bit Internet Checksum."""

from __future__ import annotations

from dataclasses import dataclass
import struct
from typing import Optional

HEADER_FORMAT = "!IIBIHH"
HEADER_STRUCT = struct.Struct(HEADER_FORMAT)
HEADER_SIZE = HEADER_STRUCT.size  # 17 bytes


def compute_checksum(data: bytes) -> int:
    """Compute the 16-bit Internet Checksum (one's complement of one's-complement sum)."""
    length = len(data)
    if length & 1:
        data = data + b"\x00"
        length += 1

    total = 0
    for i in range(0, length, 2):
        total += (data[i] << 8) | data[i + 1]

    while total >> 16:
        total = (total & 0xFFFF) + (total >> 16)

    return (~total) & 0xFFFF


@dataclass
class Packet:
    """Represents a Mini-TCP segment carried inside a UDP datagram payload."""

    seq_num: int = 0
    ack_num: int = 0
    flags: int = 0
    window: int = 0
    payload: bytes = b""
    checksum: int = 0

    @property
    def payload_len(self) -> int:
        return len(self.payload)

    def has_flag(self, flag: int) -> bool:
        return bool(self.flags & flag)

    def pack(self) -> bytes:
        """Serialize header and payload into bytes with computed 16-bit Internet Checksum."""
        payload = self.payload if isinstance(self.payload, bytes) else bytes(self.payload)
        payload_len = len(payload)
        if payload_len > 0xFFFF:
            raise ValueError(f"Payload length {payload_len} exceeds uint16 maximum (65535)")

        seq = self.seq_num & 0xFFFFFFFF
        ack = self.ack_num & 0xFFFFFFFF
        flags = self.flags & 0xFF
        window = self.window & 0xFFFFFFFF

        header_zero = HEADER_STRUCT.pack(seq, ack, flags, window, payload_len, 0)
        csum = compute_checksum(header_zero + payload)
        self.checksum = csum
        header = HEADER_STRUCT.pack(seq, ack, flags, window, payload_len, csum)
        return header + payload

    @classmethod
    def unpack(cls, raw: bytes) -> tuple[Optional["Packet"], bool]:
        """Parse raw bytes into ``(Packet, checksum_ok)`` without raising on malformed data."""
        try:
            if not isinstance(raw, (bytes, bytearray, memoryview)):
                return None, False
            raw_bytes = bytes(raw)
            if len(raw_bytes) < HEADER_SIZE:
                return None, False

            seq_num, ack_num, flags, window, payload_len, recv_checksum = HEADER_STRUCT.unpack_from(raw_bytes, 0)
            if payload_len != len(raw_bytes) - HEADER_SIZE:
                return None, False

            payload = raw_bytes[HEADER_SIZE:]
            header_zero = HEADER_STRUCT.pack(seq_num, ack_num, flags, window, payload_len, 0)
            expected_checksum = compute_checksum(header_zero + payload)
            pkt = cls(
                seq_num=seq_num,
                ack_num=ack_num,
                flags=flags,
                window=window,
                payload=payload,
                checksum=recv_checksum,
            )
            return pkt, (recv_checksum == expected_checksum)
        except Exception:
            return None, False
