import hashlib
import threading
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from chunk_protocol import CHUNK_SIZE
from download import download_file


class FakeReceiver:
    def __init__(self, on_chunk=None):
        self._on_chunk = on_chunk
        self._lock = threading.Lock()
        self.chunks = {}
        self.source_of = {}
        self.error = None
        self.registered_sources = None

    def add_sources(self, sock, source_addresses):
        self.registered_sources = source_addresses

    def stop(self):
        pass


class DownloadTest(unittest.TestCase):
    def test_download_writes_out_of_order_pieces_and_checks_hash(self):
        first_piece = b"A" * CHUNK_SIZE
        last_piece = b"final-partial-piece"
        expected_data = first_piece + last_piece
        expected_hash = hashlib.sha256(expected_data).hexdigest()

        plan = {
            "file_size": len(expected_data),
            "file_hash": expected_hash,
            "piece_sources": {
                0: 11,
                1: 11,
            },
        }

        def deliver_pieces(**kwargs):
            receiver = kwargs["receiver"]

            for piece_id, data in (
                (1, last_piece),
                (0, first_piece),
            ):
                receiver._on_chunk(11, piece_id, data)
                with receiver._lock:
                    receiver.chunks[piece_id] = data
                    receiver.source_of[piece_id] = 11

            return True, {0: 11, 1: 11}

        peer = SimpleNamespace(
            da=object(),
            peer_id=99,
            sock=object(),
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = Path(temp_dir) / "download.bin"

            with (
                patch("download.prepare_download", return_value=plan),
                patch("download.ChunkReceiver", FakeReceiver),
                patch("download.run_requests", side_effect=deliver_pieces),
            ):
                result = download_file(
                    peer=peer,
                    file_id=5,
                    output_path=output_path,
                    source_addresses={
                        11: ("127.0.0.1", 9001),
                    },
                )

            self.assertEqual(result, output_path)
            self.assertEqual(output_path.read_bytes(), expected_data)
            self.assertEqual(
                hashlib.sha256(output_path.read_bytes()).hexdigest(),
                expected_hash,
            )


if __name__ == "__main__":
    unittest.main()