import queue
import time
from collections import deque

from chunk_client import request_chunk


def run_requests(da_client, file_id, piece_sources, next_request_queue,
                 receiver, timeout=60.0):
    """
    Asks every holder for one piece, then each time a
    chunk arrives (on_chunk puts its peer_id in next_request_queue) asks the
    SAME peer for the next piece that nobody was asked for yet.
    Fast peers come back to the queue more often, so they deliver more.
    Returns (finished, requested) - requested is piece_id -> peer_id.
    """
    to_request = deque(sorted(piece_sources)) # pieces nobody was asked for
    peers = list(dict.fromkeys(piece_sources.values()))
    requested = {}
    wanted = set(piece_sources)

    def ask(peer_id):
        if not to_request:
            return
        piece_id = to_request.popleft()
        answer = request_chunk(da_client, file_id, piece_id, peer_id)
        if answer is None or answer.get("action") == "ERROR" \
                or answer.get("status") == "ERROR":
            print(f"request of piece {piece_id} from peer {peer_id} failed: {answer}")
            to_request.appendleft(piece_id) # someone else will take it
            return
        requested[piece_id] = peer_id

    for peer_id in peers: # first round
        ask(peer_id)

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            ask(next_request_queue.get(timeout=0.2))
        except queue.Empty:
            pass
        with receiver._lock:
            if wanted <= receiver.chunks.keys():
                return True, requested
    return False, requested