import queue
import time
from collections import deque

from chunk_client import request_chunk


def run_requests(
    da_client,
    file_id,
    piece_sources,
    next_request_queue,
    receiver,
    piece_timeout=15.0,
    da_request_timeout=3.0,
    max_attempts_per_peer=1,
):
    """
    Request pieces while allowing only one active piece per source peer.

    A piece delivery timeout counts as a failed attempt for that peer.
    Once the peer reaches max_attempts_per_peer for a piece, it is excluded
    from this file transfer. Missing pieces wait for a free eligible peer.

    Returns (finished, requested), where requested maps piece IDs to peers
    whose requests were accepted by the DA.
    """
    if piece_timeout <= 0:
        raise ValueError("piece_timeout must be positive")
    if da_request_timeout <= 0:
        raise ValueError("da_request_timeout must be positive")
    if (
        isinstance(max_attempts_per_peer, bool)
        or not isinstance(max_attempts_per_peer, int)
        or max_attempts_per_peer < 1
    ):
        raise ValueError("max_attempts_per_peer must be a positive integer")

    wanted = set(piece_sources)
    if not wanted:
        return True, {}

    source_peer_ids = list(dict.fromkeys(piece_sources.values()))
    if not source_peer_ids:
        print("Download failed: no source peers are available", flush=True)
        return False, {}

    pending = deque(sorted(wanted))
    retry_pending = deque()

    states = {piece_id: "pending" for piece_id in wanted}
    attempts = {piece_id: {} for piece_id in wanted}
    in_flight = {}
    busy_peers = {}
    excluded_peers = set()
    requested = {}

    def update_completed():
        with receiver._lock:
            receiver_error = getattr(receiver, "error", None)
            completed = wanted.intersection(receiver.chunks)

        if receiver_error is not None:
            raise RuntimeError("Chunk receiver callback failed") from receiver_error

        for piece_id in completed:
            if states[piece_id] == "completed":
                continue

            states[piece_id] = "completed"
            details = in_flight.pop(piece_id, None)

            if details is not None:
                peer_id = details["peer_id"]
                if busy_peers.get(peer_id) == piece_id:
                    del busy_peers[peer_id]

        return completed

    def take_piece_for_peer(peer_id):
        for work_queue in (retry_pending, pending):
            for index, piece_id in enumerate(work_queue):
                if states[piece_id] != "pending":
                    continue
                if attempts[piece_id].get(peer_id, 0) >= max_attempts_per_peer:
                    continue

                del work_queue[index]
                return piece_id

        return None

    def assign_piece(peer_id):
        if peer_id in excluded_peers or peer_id in busy_peers:
            return False

        piece_id = take_piece_for_peer(peer_id)
        if piece_id is None:
            return False

        answer = request_chunk(
            da_client,
            file_id,
            piece_id,
            peer_id,
            timeout=da_request_timeout,
        )

        if answer is None:
            raise TimeoutError(
                f"DA did not acknowledge the request for piece {piece_id}"
            )

        if answer.get("action") == "ERROR":
            raise RuntimeError(
                f"DA rejected the request for piece {piece_id}: "
                f"{answer.get('message', 'unknown error')}"
            )

        accepted = (
            answer.get("action") == "CHUNK_REQUESTED"
            and answer.get("status") == "SUCCESS"
            and answer.get("piece_id") == piece_id
            and answer.get("source_peer_id") == peer_id
        )
        if not accepted:
            raise RuntimeError(
                f"Unexpected DA response for piece {piece_id}: {answer}"
            )

        attempts[piece_id][peer_id] = (
            attempts[piece_id].get(peer_id, 0) + 1
        )
        states[piece_id] = "in_flight"
        in_flight[piece_id] = {
            "peer_id": peer_id,
            "deadline": time.monotonic() + piece_timeout,
        }
        busy_peers[peer_id] = piece_id
        requested[piece_id] = peer_id

        print(
            f"Requested piece {piece_id} from peer {peer_id} "
            f"(attempt {attempts[piece_id][peer_id]}/"
            f"{max_attempts_per_peer})",
            flush=True,
        )
        return True

    def assign_available(preferred_peer_id=None):
        ordered_peers = []

        if preferred_peer_id in source_peer_ids:
            ordered_peers.append(preferred_peer_id)

        ordered_peers.extend(
            peer_id
            for peer_id in source_peer_ids
            if peer_id not in ordered_peers
        )

        for peer_id in ordered_peers:
            if peer_id in excluded_peers or peer_id in busy_peers:
                continue

            if not retry_pending and not pending:
                return

            assign_piece(peer_id)

    assign_available()

    while True:
        completed = update_completed()
        if wanted <= completed:
            return True, requested

        now = time.monotonic()
        expired = [
            (piece_id, details["peer_id"])
            for piece_id, details in in_flight.items()
            if details["deadline"] <= now
        ]

        for piece_id, peer_id in expired:
            attempt_count = attempts[piece_id].get(peer_id, 0)

            if attempt_count >= max_attempts_per_peer:
                excluded_peers.add(peer_id)
                receiver.exclude_source(peer_id)

                print(
                    f"Peer {peer_id} reached its attempt limit and is "
                    "excluded for this download.",
                    flush=True,
                )

            completed = update_completed()
            if piece_id in completed:
                continue

            in_flight.pop(piece_id, None)
            if busy_peers.get(peer_id) == piece_id:
                del busy_peers[peer_id]

            states[piece_id] = "pending"
            requested.pop(piece_id, None)
            retry_pending.appendleft(piece_id)

            print(
                f"Piece {piece_id} timed out after {piece_timeout:.1f}s; "
                "it will be assigned to an eligible free peer.",
                flush=True,
            )

        assign_available()

        if not in_flight and (retry_pending or pending):
            print(
                "Download failed: no eligible source peer can receive "
                "the remaining pieces.",
                flush=True,
            )
            for piece_id in retry_pending:
                states[piece_id] = "failed"
            for piece_id in pending:
                states[piece_id] = "failed"
            return False, requested

        if not in_flight:
            return False, requested

        next_deadline = min(
            details["deadline"]
            for details in in_flight.values()
        )
        wait_time = max(
            0.01,
            min(0.2, next_deadline - time.monotonic()),
        )

        try:
            completed_peer_id = next_request_queue.get(timeout=wait_time)
        except queue.Empty:
            continue

        update_completed()
        assign_available(preferred_peer_id=completed_peer_id)