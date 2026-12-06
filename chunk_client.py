"""
The TARGET side of the chunk download (the peer that wants the file).

The receiver does not know IP addresses of the senders in any other way than
"this socket belongs to peer_id X". The target's dict piece_id -> peer_id
tells the DA whom to ask, and the piece_id inside the chunk tells us which
request was answered.
"""

import json
import socket
import threading
import time
import queue
import hashlib


from chunk_protocol import CHUNK_SIZE, ChunkAssembler

MAX_PACKET_SIZE = 4096

DEBUG_TEST = False #Change it to True if you want to see debug tests.

# target side: the request to the DA

def build_chunk_request(peer_id, file_id, piece_id, source_peer_id):
    """
    The message the target sends to the DA:
      peer_id - me (the target)
      file_id - the file I download
      piece_id - the request number = the number of the 1 MB piece
      source_peer_id - the peer I ask to send this piece
    """
    return {
        "action": "REQUEST_CHUNK",
        "peer_id": peer_id,
        "file_id": file_id,
        "piece_id": piece_id,
        "source_peer_id": source_peer_id,
    }

def request_file_info(sock, da_address, file_id, timeout=3.0):
    """
    Requests file information from the DA over UDP.
    Returns the response dict, or None if sending or receiving fails.
    """
    message = {
        "action" : "FILE_INFO",
        "file_id" : file_id
    }

    try:
        sock.sendto(json.dumps(message).encode(), da_address)
    except OSError:
        return None

    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        sock.settimeout(remaining)
        try:
            data = sock.recv(MAX_PACKET_SIZE)
        except (socket.timeout, OSError):
            return None
        try:
            answer = json.loads(data.decode())
        except (UnicodeDecodeError, ValueError):
            continue
        if isinstance(answer, dict):
            return answer

def request_chunk(sock, da_address, peer_id, file_id, piece_id, source_peer_id, timeout=3.0):
    """
    Sends the request to the DA over a UDP socket and waits for the DA's answer.
    Returns the answer (dict), or None if no valid answer arrived in time.
    Use a separate socket for the DA, not one of the sockets of ChunkReceiver.
    """
    message = build_chunk_request(peer_id, file_id, piece_id, source_peer_id)
    try:
        sock.sendto(json.dumps(message).encode(), da_address)
    except OSError:
        return None

    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        sock.settimeout(remaining)
        try:
            data = sock.recv(MAX_PACKET_SIZE)
        except (socket.timeout, OSError):
            return None
        try:
            answer = json.loads(data.decode())
        except (UnicodeDecodeError, ValueError):
            continue
        if isinstance(answer, dict):
            return answer

def get_piece_ids(file_size):
    """
    Returns the piece IDs needed to cover a file of the given size.
    The final piece may be smaller than CHUNK_SIZE; an empty file has no pieces.
    """
    if isinstance(file_size, bool) or not isinstance(file_size, int) or file_size<0 :
        raise ValueError("file_size must be a non-negative integer")
    piece_count = (file_size + CHUNK_SIZE -1) // CHUNK_SIZE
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

def prepare_download(sock, da_address, file_id, target_peer_id):
    """
    Gets file information from the DA and assigns each piece to a source peer.
    Returns a dict containing file_size, file_hash, and piece_sources.
    Raises TimeoutError if the DA does not respond, or RuntimeError on failure.
    """
    file_info = request_file_info(sock, da_address, file_id)
    if file_info is None:
        raise TimeoutError("No vaild FILE_INFO response from the DA")
    if file_info.get("status") != "SUCCESS":
        raise RuntimeError(file_info.get("message", "FILE_INFO request filed"))
    piece_sources = assign_pieces_to_peer(
        get_piece_ids(file_info["file_size"]),
        file_info["peers"],
        target_peer_id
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
        if isinstance(piece_id, bool) or not isinstance(piece_id, int) or piece_id < 0:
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
        """
        on_chunk(peer_id, piece_id, data) is called from the thread of the
        socket that received the last fragment.
        In the final Peer it will be the func that saves the chunks and asks
        the same peer for the next one.
        """
        self._on_chunk = on_chunk
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._threads = []
        self.chunks = {} # piece_id -> bytes (completed chunks)
        self.source_of = {} # piece_id -> peer_id that delivered it

    def add_source(self, peer_id, sock, expected_address=None):
        """
        Starts receiving from one peer on 'sock'.
        expected_address - (ip, port) of that peer: packets from anyone else are
        ignored. The socket stays owned by the caller (the receiver never closes it).
        """
        try:
            # a chunk arrives as ~900 packets in a burst, so ask for a big buffer
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        except OSError:
            pass
        assembler = ChunkAssembler()
        thread = threading.Thread(
            target=self._listen, args=(peer_id, sock, expected_address, assembler), daemon=True)
        self._threads.append(thread)
        thread.start()

    def _listen(self, peer_id, sock, expected_address, assembler):
        while not self._stop.is_set():
            sock.settimeout(0.2) # wake up often, to notice stop()
            try:
                packet, sender = sock.recvfrom(MAX_PACKET_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                return # the socket was closed
            if expected_address is not None and sender != expected_address:
                continue

            done = assembler.add_packet(packet) # KEEPALIVE for example, returns None
            if done is None:
                continue
            piece_id, data = done

            with self._lock:
                if piece_id in self.chunks:
                    continue # a second copy of a finished piece
                self.chunks[piece_id] = data
                self.source_of[piece_id] = peer_id

            if self._on_chunk is not None:
                try:
                    self._on_chunk(peer_id, piece_id, data)
                except Exception as e: # a bug in the callback must not kill the thread
                    print(f"on_chunk failed for piece {piece_id}: {e}")

    def wait_for(self, piece_ids, timeout=30.0):
        """True when all piece_ids arrived, False if the timeout ended first."""
        wanted = set(piece_ids)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if wanted <= self.chunks.keys(): # checking if "wanted"  are in "chunks"
                    return True
            time.sleep(0.01)
        return False

    def stop(self):
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=1.0)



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

