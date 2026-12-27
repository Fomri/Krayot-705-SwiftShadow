"""
A chunk is CHUNK_SIZE (1 MB) of the file, but one UDP packet cannot carry 1 MB,
so a chunk is split into small fragments.

Everything is in network byte order (big endian).

NOTE: there is no reliability yet. A lost fragment means the chunk never
completes (ChunkAssembler.missing() tells which ones). Reliability (RUDP) is
iteration 5. In iteration 4 the piece_id moves inside the encrypted payload.
"""

import struct

CHUNK_SIZE = 1024 * 1024 # 1 MB, the size of one request
FRAGMENT_PAYLOAD = 1200 # bytes of file data in one UDP packet
MAGIC = b"SC" # a "signature" to recognize packets that aren't a relevant chunk
_HEADER = struct.Struct("!2sIHH") # defines the first 10 bytes (big endian, a 2 byte string, a positive int, a positive short, and a positive int again)
HEADER_SIZE = _HEADER.size # 10 bytes


def split_chunk(piece_id, data):
    """
    Splits one chunk (bytes, at most CHUNK_SIZE) into a list of UDP packets.
    The sender sends these packets one by one.
    """
    if not isinstance(data, (bytes, bytearray)) or len(data) == 0:
        raise ValueError("data must be non-empty bytes")
    if len(data) > CHUNK_SIZE:
        raise ValueError("a chunk is at most CHUNK_SIZE bytes")
    if not (0 <= piece_id < 2 ** 32):
        raise ValueError("piece_id out of range")

    parts = [data[i:i + FRAGMENT_PAYLOAD] for i in range(0, len(data), FRAGMENT_PAYLOAD)]
    total = len(parts)
    return [_HEADER.pack(MAGIC, piece_id, index, total) + bytes(part)
            for index, part in enumerate(parts)]


def parse_packet(packet):
    """
    Returns (piece_id, index, total, payload).
    Raises ValueError if the packet is not a chunk fragment (for example a
    KEEPALIVE packet, or a corrupted one) - the receiver ignores those.
    """
    if len(packet) <= HEADER_SIZE:
        raise ValueError("packet too short")
    magic, piece_id, index, total = _HEADER.unpack_from(packet)
    if magic != MAGIC:
        raise ValueError("not a chunk packet")
    if total == 0 or index >= total:
        raise ValueError("bad fragment numbers")
    return piece_id, index, total, packet[HEADER_SIZE:]


class ChunkAssembler:
    """
    Collects the fragments of the chunks of ONE sender (one socket), in any
    order, and returns the chunk when all its fragments arrived.
    """

    def __init__(self):
        self._fragments = {} # piece_id -> {"total": int, "parts": {index: bytes}}

    def add_packet(self, packet):
        """
        Adds one UDP packet. Returns (piece_id, chunk_bytes) when this packet
        completed a chunk, otherwise None. Bad packets and duplicates are ignored.
        """
        try:
            piece_id, index, total, payload = parse_packet(packet)
        except ValueError:
            return None

        entry = self._fragments.get(piece_id)
        if entry is None:
            entry = {"total": total, "parts": {}}
            self._fragments[piece_id] = entry
        elif entry["total"] != total:
            return None # contradicts the earlier fragments

        entry["parts"][index] = payload # a duplicate just overwrites itself
        if len(entry["parts"]) < entry["total"]:
            return None

        chunk = b"".join(entry["parts"][i] for i in range(entry["total"]))
        del self._fragments[piece_id]
        return piece_id, chunk

    def missing(self, piece_id): # will be in use in iteration 5
        """Indexes of the fragments not received yet, or None if piece_id is unknown."""
        entry = self._fragments.get(piece_id)
        if entry is None:
            return None
        return [i for i in range(entry["total"]) if i not in entry["parts"]]

    def pending_pieces(self): # will be in use in iteration 5
        """piece_ids that started to arrive but are not complete."""
        return list(self._fragments)