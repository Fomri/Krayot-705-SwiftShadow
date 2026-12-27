"""
The TARGET side of the chunk download (the peer that wants the file).

The receiver does not know IP addresses of the senders in any other way than
"this socket belongs to peer_id X". The target's dict piece_id -> peer_id
tells the DA whom to ask, and the piece_id inside the chunk tells us which
request was answered.
"""

import hashlib
import json
import queue
import socket
import threading
import time

from chunk_protocol import CHUNK_SIZE, ChunkAssembler, parse_packet

MAX_PACKET_SIZE = 4096

DEBUG_TEST = False #Change it to True if you want to see debug tests.

# target side: the request to the DA

def build_chunk_request(file_id, piece_id, source_peer_id):
    return {
        "action": "REQUEST_CHUNK",
        "file_id": file_id,
        "piece_id": piece_id,
        "source_peer_id": source_peer_id,
    }


def request_file_info(da_client, file_id, timeout=3.0):
    message = {
        "action": "FILE_INFO",
        "file_id": file_id,
    }

    return da_client.request(
        message,
        timeout=timeout,
        actions={"FILE_INFO", "ERROR"},
        predicate=lambda response: response.get("file_id") == file_id,
    )


def request_chunk(
    da_client,
    file_id,
    piece_id,
    source_peer_id,
    timeout=3.0,
):
    message = build_chunk_request(file_id, piece_id, source_peer_id)

    return da_client.request(
        message,
        timeout=timeout,
        actions={"CHUNK_REQUESTED", "ERROR"},
        predicate=lambda response: (
            response.get("piece_id") == piece_id
            and response.get("source_peer_id") == source_peer_id
        ),
    )


def get_piece_ids(file_size):
    """
    Returns the piece IDs needed to cover a file of the given size.
    The final piece may be smaller than CHUNK_SIZE; an empty file has no pieces.
    """
    if isinstance(file_size, bool) or not isinstance(file_size, int) or file_size < 0:
        raise ValueError("file_size must be a non-negative integer")

    piece_count = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
    if piece_count > 2**32:
        raise ValueError("file has too many pieces for the current piece_id format")

    return range(piece_count)


def assign_pieces_to_peer(piece_ids, peers, target_peer_id):
    """
    Assigns each piece to a non-target peer in round-robin order.
    Returns a dict mapping each piece_id to its source peer_id.
    """
    source_peer_ids = list(dict.fromkeys(
        peer["peer_id"]
        for peer in peers
        if peer["peer_id"] != target_peer_id
    ))
    piece_ids = list(piece_ids)

    if piece_ids and not source_peer_ids:
        raise ValueError("There's no any available peer holds this file.")

    return {
        piece_id: source_peer_ids[index % len(source_peer_ids)]
        for index, piece_id in enumerate(piece_ids)
    }


def prepare_download(da_client, file_id, target_peer_id):
    file_info = request_file_info(da_client, file_id)

    if file_info is None:
        raise TimeoutError("No valid FILE_INFO response from the DA")

    if file_info.get("status") != "SUCCESS":
        raise RuntimeError(
            file_info.get("message", "FILE_INFO request failed")
        )

    piece_sources = assign_pieces_to_peer(
        get_piece_ids(file_info["file_size"]),
        file_info["peers"],
        target_peer_id,
    )

    return {
        "file_size": file_info["file_size"],
        "file_hash": file_info["file_hash"],
        "piece_sources": piece_sources,
    }


def make_on_chunk(output_file, file_size, next_request_queue):
    """
    Creates a callback that validates and writes completed chunks at their
    file offsets, then queues the source peer for its next request.
    """
    write_lock = threading.Lock()

    def on_chunk(peer_id, piece_id, data):
        if (
            isinstance(piece_id, bool)
            or not isinstance(piece_id, int)
            or piece_id < 0
        ):
            raise ValueError("piece_id must be a non-negative integer")

        start_byte = piece_id * CHUNK_SIZE
        if start_byte >= file_size:
            raise ValueError("piece_id is beyond the end of the file")

        expected_length = min(CHUNK_SIZE, file_size - start_byte)
        if not isinstance(data, bytes) or len(data) != expected_length:
            raise ValueError("chunk has unexpected size")

        with write_lock:
            output_file.seek(start_byte)
            written = output_file.write(data)
            if written != expected_length:
                raise OSError("Could not write the complete chunk")
            output_file.flush()

        next_request_queue.put(peer_id)

    return on_chunk


def validate_file_hash(file_path, expected_hash):
    if (
        not isinstance(expected_hash, str)
        or len(expected_hash) != 64
        or any(char not in "0123456789abcdefABCDEF" for char in expected_hash)
    ):
        raise ValueError("expected_hash must be a SHA-256 hex digest")

    digest = hashlib.sha256()
    with open(file_path, "rb") as file:
        while True:
            block = file.read(1024 * 1024)
            if not block:
                break
            digest.update(block)

    return digest.hexdigest() == expected_hash.lower()


# parallel receiving

class ChunkReceiver:
    def __init__(self, on_chunk=None):
        self._on_chunk = on_chunk
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._socket = None
        self._thread = None
        self._source_by_address = {}
        self._assemblers = {}
        self._unfiltered_peer_id = None
        self._excluded_sources = set()
        self.chunks = {}
        self.source_of = {}
        self.error = None
        self._fragment_progress = {}

    def add_source(self, peer_id, sock, expected_address=None):
        self._register_sources(
            sock,
            {peer_id: expected_address},
        )

    def add_sources(self, sock, source_addresses):
        """
        Register all source peers on one shared UDP socket.

        source_addresses maps peer_id to its expected (ip, port).
        """
        if not isinstance(source_addresses, dict) or not source_addresses:
            raise ValueError("source_addresses must be a non-empty dict")

        self._register_sources(sock, source_addresses)

    def _register_sources(self, sock, sources):
        if sock is None:
            raise ValueError("UDP socket is required")

        with self._lock:
            if self._socket is not None and self._socket is not sock:
                raise ValueError(
                    "All sources must use the same UDP socket"
                )

            existing_peers = set(self._assemblers)
            new_peers = existing_peers | set(sources)

            unfiltered = [
                peer_id
                for peer_id, address in sources.items()
                if address is None
            ]

            if unfiltered and len(new_peers) > 1:
                raise ValueError(
                    "An expected address is required when receiving "
                    "from multiple peers"
                )

            for peer_id, address in sources.items():
                if address is not None:
                    if (
                        not isinstance(address, tuple)
                        or len(address) != 2
                        or not isinstance(address[0], str)
                        or isinstance(address[1], bool)
                        or not isinstance(address[1], int)
                        or not 1 <= address[1] <= 65535
                    ):
                        raise ValueError(
                            f"Invalid UDP address for peer {peer_id}"
                        )

                    existing_peer = self._source_by_address.get(address)
                    if (
                        existing_peer is not None
                        and existing_peer != peer_id
                    ):
                        raise ValueError(
                            "Two peers cannot share the same source address"
                        )

                    self._source_by_address[address] = peer_id
                else:
                    self._unfiltered_peer_id = peer_id

                self._assemblers.setdefault(peer_id, ChunkAssembler())

            self._socket = sock
            start_thread = self._thread is None

            if start_thread:
                self._thread = threading.Thread(
                    target=self._listen,
                    daemon=True,
                )
                thread = self._thread

        try:
            sock.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_RCVBUF,
                4 * 1024 * 1024,
            )
        except OSError:
            pass

        if start_thread:
            thread.start()

    def _listen(self):
        while not self._stop.is_set():
            try:
                self._socket.settimeout(0.2)
                packet, sender = self._socket.recvfrom(MAX_PACKET_SIZE)
            except socket.timeout:
                self._log_idle_fragments()
                continue
            except ConnectionResetError:
                continue
            except OSError:
                return

            try:
                piece_id, index, total, payload = parse_packet(packet)
            except ValueError:
                continue

            progress_lines = []
            completed = None

            with self._lock:
                peer_id = self._source_by_address.get(
                    sender,
                    self._unfiltered_peer_id,
                )

                if peer_id is None or peer_id in self._excluded_sources:
                    continue

                assembler = self._assemblers.get(peer_id)
                if assembler is None or piece_id in self.chunks:
                    continue

                progress_lines = self._track_fragment_locked(
                    peer_id,
                    piece_id,
                    index,
                    total,
                    payload,
                )

                completed = assembler.add_packet(packet)

                if completed is not None:
                    piece_id, data = completed
                    self._fragment_progress.pop((peer_id, piece_id), None)
                    progress_lines.append(
                        f"CHUNK_ASSEMBLED peer_id={peer_id} "
                        f"piece_id={piece_id} bytes_arrived={len(data)} "
                        f"fragments={total}/{total}"
                    )

            for line in progress_lines:
                print(line, flush=True)

            if completed is None:
                continue

            if self._on_chunk is not None:
                try:
                    self._on_chunk(peer_id, piece_id, data)
                except Exception as error:
                    with self._lock:
                        self.error = error
                    print(
                        f"on_chunk failed for piece {piece_id}: {error}",
                        flush=True,
                    )
                    continue

            with self._lock:
                self.chunks[piece_id] = data
                self.source_of[piece_id] = peer_id

    def wait_for(self, piece_ids, timeout=30.0):
        wanted = set(piece_ids)
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            with self._lock:
                if wanted <= self.chunks.keys():
                    return True
            time.sleep(0.01)

        return False

    def stop(self):
        self._stop.set()
        if (
            self._thread is not None
            and self._thread is not threading.current_thread()
        ):
            self._thread.join()

    def exclude_source(self, peer_id):
        with self._lock:
            self._excluded_sources.add(peer_id)

    def _track_fragment_locked(
        self,
        peer_id,
        piece_id,
        index,
        total,
        payload,
    ):
        key = (peer_id, piece_id)
        state = self._fragment_progress.get(key)

        if state is None:
            state = {
                "total": total,
                "indexes": set(),
                "bytes_arrived": 0,
                "last_packet_at": time.monotonic(),
                "last_milestone": 0,
                "idle_logged": False,
            }
            self._fragment_progress[key] = state
        elif state["total"] != total:
            return []

        state["last_packet_at"] = time.monotonic()
        state["idle_logged"] = False

        if index in state["indexes"]:
            return []

        state["indexes"].add(index)
        state["bytes_arrived"] += len(payload)

        received = len(state["indexes"])
        lines = []

        if received == 1:
            lines.append(
                f"FRAGMENT_FIRST peer_id={peer_id} piece_id={piece_id} "
                f"bytes_arrived={state['bytes_arrived']} "
                f"fragments={received}/{total}"
            )

        milestone = min(10, received * 10 // total)
        if milestone > state["last_milestone"]:
            state["last_milestone"] = milestone
            lines.append(
                f"FRAGMENT_PROGRESS peer_id={peer_id} piece_id={piece_id} "
                f"progress={milestone * 10}% "
                f"bytes_arrived={state['bytes_arrived']} "
                f"fragments={received}/{total}"
            )

        return lines

    def _log_idle_fragments(self):
        now = time.monotonic()
        lines = []

        with self._lock:
            for (peer_id, piece_id), state in self._fragment_progress.items():
                idle_seconds = now - state["last_packet_at"]

                if state["idle_logged"] or idle_seconds < 3.0:
                    continue

                state["idle_logged"] = True
                lines.append(
                    f"CHUNK_IDLE peer_id={peer_id} piece_id={piece_id} "
                    f"bytes_arrived={state['bytes_arrived']} "
                    f"fragments={len(state['indexes'])}/{state['total']} "
                    f"idle_seconds={idle_seconds:.1f}"
                )

        for line in lines:
            print(line, flush=True)


if DEBUG_TEST:
    def print_test(name, actual, expected):
        """Prints whether an actual test value matches its expected value."""
        result = "PASS" if actual == expected else "FAIL"
        print(f"{result}: {name} | expected={expected}, actual={actual}")

    print_test("empty file", list(get_piece_ids(0)), [])
    print_test("exactly one chunk", list(get_piece_ids(CHUNK_SIZE)), [0])
    print_test("one byte over a chunk", list(get_piece_ids(CHUNK_SIZE + 1)), [0, 1])

    peers = [{"peer_id": 10}, {"peer_id": 20}]
    print_test(
        "round-robin assignment",
        assign_pieces_to_peer(range(5), peers, 99),
        {0: 10, 1: 20, 2: 10, 3: 20, 4: 10},
    )

    peers_including_target = [
        {"peer_id": 99},
        {"peer_id": 10},
        {"peer_id": 20},
    ]
    mapping = assign_pieces_to_peer(range(3), peers_including_target, 99)
    print_test(
        "target is never assigned as a source",
        99 not in mapping.values(),
        True,
    )

    try:
        assign_pieces_to_peer([0], [{"peer_id": 99}], 99)
    except ValueError:
        print("PASS: no other source peer")
    else:
        print("FAIL: no other source peer | expected ValueError")

    file_size = 10 * CHUNK_SIZE + CHUNK_SIZE // 2
    piece_ids = get_piece_ids(file_size)
    last_piece_size = file_size - piece_ids[-1] * CHUNK_SIZE

    print_test("10.5 MiB file has 11 pieces", len(piece_ids), 11)
    print_test("last piece is 0.5 MiB", last_piece_size, CHUNK_SIZE // 2)