import queue
from contextlib import ExitStack
from pathlib import Path

from chunk_client import (
    ChunkReceiver,
    make_on_chunk,
    prepare_download,
    validate_file_hash,
)
from chunk_requester import run_requests


class DownloadSession:
    def __init__(
        self,
        plan,
        output_path,
        output_file,
        receiver,
        next_request_queue,
    ):
        self.plan = plan
        self.output_path = output_path
        self.output_file = output_file
        self.receiver = receiver
        self.next_request_queue = next_request_queue
        self._closed = False

    def close(self):
        if self._closed:
            return

        self._closed = True
        try:
            self.receiver.stop()
        finally:
            self.output_file.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def create_download_session(
    peer,
    file_id,
    output_path,
    source_addresses,
):
    """
    Prepare a download using the already-connected PeerClient.

    source_addresses maps each source peer_id to the UDP address established
    for that peer by the hole-punching phase.
    """
    if peer.da is None or peer.peer_id is None:
        raise ConnectionError("Connect the Peer to the DA before downloading")

    if not isinstance(source_addresses, dict):
        raise TypeError("source_addresses must be a dict")

    plan = prepare_download(
        peer.da,
        file_id,
        peer.peer_id,
    )

    required_sources = set(plan["piece_sources"].values())
    missing_sources = required_sources - source_addresses.keys()
    if missing_sources:
        raise ValueError(
            f"Missing UDP addresses for source peers: "
            f"{sorted(missing_sources)}"
        )

    selected_addresses = {
        source_peer_id: source_addresses[source_peer_id]
        for source_peer_id in required_sources
    }

    path = Path(output_path)
    next_request_queue = queue.Queue()

    with ExitStack() as stack:
        output_file = stack.enter_context(path.open("wb"))
        output_file.truncate(plan["file_size"])

        receiver = ChunkReceiver(
            on_chunk=make_on_chunk(
                output_file,
                plan["file_size"],
                next_request_queue,
            )
        )
        stack.callback(receiver.stop)

        if selected_addresses:
            receiver.add_sources(
                peer.sock,
                selected_addresses,
            )

        session = DownloadSession(
            plan=plan,
            output_path=path,
            output_file=output_file,
            receiver=receiver,
            next_request_queue=next_request_queue,
        )

        stack.pop_all()
        return session


def download_file(
    peer,
    file_id,
    output_path,
    source_addresses,
    piece_timeout=15.0,
    da_request_timeout=3.0,
    max_attempts_per_peer=1,
):
    session = create_download_session(
        peer,
        file_id,
        output_path,
        source_addresses,
    )

    try:
        finished, _ = run_requests(
            da_client=peer.da,
            file_id=file_id,
            piece_sources=session.plan["piece_sources"],
            next_request_queue=session.next_request_queue,
            receiver=session.receiver,
            piece_timeout=piece_timeout,
            da_request_timeout=da_request_timeout,
            max_attempts_per_peer=max_attempts_per_peer,
        )

        if not finished:
            raise RuntimeError("Download could not complete all pieces")

        session.output_file.flush()
    finally:
        session.close()

    if not validate_file_hash(
        session.output_path,
        session.plan["file_hash"],
    ):
        raise ValueError("Downloaded file SHA-256 does not match FILE_INFO")

    return session.output_path