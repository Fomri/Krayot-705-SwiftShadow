import hashlib
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import chunk_source
import download
import peer_client
from chunk_protocol import CHUNK_SIZE, split_chunk
from peer_client import PeerClient


ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = Path(__file__).resolve().parent
PEER_A_DIR = TESTS_DIR / "Peer A files"
PEER_B_DIR = TESTS_DIR / "Peer B files"
PEER_C_DIR = TESTS_DIR / "Peer C files"
FILE_NAME = "Example.jpg"
OUTPUT_PATH = PEER_A_DIR / FILE_NAME
LOG_PATH = TESTS_DIR / "three_peer_live_download.log"

PEER_A_ID = 1
PEER_B_ID = 2
PEER_C_ID = 3

RUN_LIVE_TEST_ENV = "SWIFTSHADOW_RUN_LIVE_DOWNLOAD_TEST"


class TeeStdout:
    def __init__(self, console, log_file):
        self.console = console
        self.log_file = log_file
        self.lock = threading.Lock()

    def write(self, text):
        with self.lock:
            self.console.write(text)
            self.log_file.write(text)
            self.console.flush()
            self.log_file.flush()
        return len(text)

    def flush(self):
        with self.lock:
            self.console.flush()
            self.log_file.flush()


@unittest.skipUnless(
    os.environ.get(RUN_LIVE_TEST_ENV) == "1",
    f"Set {RUN_LIVE_TEST_ENV}=1 to run live-DA tests",
)
class ThreePeerLiveDownloadTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        LOG_PATH.write_text(
            "SwiftShadow three-peer live download tests\n",
            encoding="utf-8",
        )

    def setUp(self):
        self.log_file = LOG_PATH.open("a", encoding="utf-8")
        self.original_stdout = sys.stdout
        sys.stdout = TeeStdout(self.original_stdout, self.log_file)

        self.peers = []
        self.sent_bytes = {PEER_B_ID: 0, PEER_C_ID: 0}
        self.sent_lock = threading.Lock()
        self.peer_id_by_socket = {}
        self.peer_id_by_directory = {}

        self.addCleanup(self.log_file.close)
        self.addCleanup(self._restore_stdout)
        self.addCleanup(self._cleanup)

        self.log(f"\n========== {self._testMethodName} ==========")

        PEER_A_DIR.mkdir(parents=True, exist_ok=True)
        if OUTPUT_PATH.exists():
            self.log(f"Removing previous test output: {OUTPUT_PATH}")
            OUTPUT_PATH.unlink()

        self.peer_b_file = PEER_B_DIR / FILE_NAME
        self.peer_c_file = PEER_C_DIR / FILE_NAME

        self.assertTrue(self.peer_b_file.is_file(), f"Missing {self.peer_b_file}")
        self.assertTrue(self.peer_c_file.is_file(), f"Missing {self.peer_c_file}")

        self.expected_data = self.peer_b_file.read_bytes()
        peer_c_data = self.peer_c_file.read_bytes()

        self.assertEqual(
            peer_c_data,
            self.expected_data,
            "Peer B and Peer C must start with identical Example.jpg files",
        )
        self.assertGreaterEqual(
            len(self.expected_data),
            7 * CHUNK_SIZE,
            "Example.jpg must be large enough for the planned 6/2 MiB split",
        )

        self.file_size = len(self.expected_data)
        self.expected_hash = hashlib.sha256(self.expected_data).hexdigest()

        file_metadata = {
            "file_name": FILE_NAME,
            "file_size": self.file_size,
            "file_hash": self.expected_hash,
        }

        self.log(f"Source file size: {self.file_size} bytes")
        self.log(f"Expected hash prefix: {self.expected_hash[:5]}")
        self.log("Registering Peer B=2, Peer C=3, and Peer A=1 with the live DA.")
        self.log("For this one-machine test, advertised UDP addresses use localhost.")

        self.peer_b = self._register_peer(
            PEER_B_ID,
            files=[file_metadata],
        )
        self.peer_c = self._register_peer(
            PEER_C_ID,
            files=[file_metadata],
        )
        self.peer_a = self._register_peer(
            PEER_A_ID,
            files=[],
        )

        file_entry = next(
            (
                entry
                for entry in self.peer_b.file_catalog
                if entry.get("file_name") == FILE_NAME
            ),
            None,
        )
        self.assertIsNotNone(file_entry, "The DA did not return Example.jpg")
        self.file_id = file_entry["file_id"]

        self.log(f"DA file_id for {FILE_NAME}: {self.file_id}")

        self.source_addresses = {
            PEER_B_ID: self._punch_to(self.peer_b),
            PEER_C_ID: self._punch_to(self.peer_c),
        }

        self.peer_id_by_socket = {
            self.peer_b.sock: PEER_B_ID,
            self.peer_c.sock: PEER_C_ID,
        }

    def _restore_stdout(self):
        sys.stdout = self.original_stdout

    def _cleanup(self):
        for peer in reversed(self.peers):
            peer.close()

        if OUTPUT_PATH.exists():
            self.log(f"Removing test output: {OUTPUT_PATH}")
            OUTPUT_PATH.unlink()

    def log(self, message):
        print(message, flush=True)

    def _register_peer(self, peer_id, files):
        peer = PeerClient(peer_id=peer_id, files=files)
        self.peers.append(peer)

        def localhost_address(sock, *_args):
            return "127.0.0.1", sock.getsockname()[1]

        with patch(
            "peer_client.discover_public_address",
            side_effect=localhost_address,
        ):
            address = peer.register(timeout=15)

        self.assertIsNotNone(
            address,
            f"Peer {peer_id} failed to connect to the DA: {peer.last_error}",
        )
        self.assertEqual(peer.peer_id, peer_id)
        self.log(f"Peer {peer_id} connected at {address}")
        return peer

    def _punch_to(self, source_peer):
        result = {}
        errors = []
        waiting = threading.Event()

        def wait_for_requester():
            waiting.set()
            try:
                result["address"] = source_peer.wait_for_punch(timeout=20)
            except Exception as error:
                errors.append(error)

        thread = threading.Thread(target=wait_for_requester, daemon=True)
        thread.start()
        self.assertTrue(waiting.wait(timeout=2))
        time.sleep(0.05)

        requester_address = self.peer_a.request_punch(
            source_peer.peer_id,
            timeout=20,
        )

        thread.join(timeout=21)
        self.assertFalse(thread.is_alive(), "Hole-punch responder did not finish")
        self.assertFalse(errors, errors)
        self.assertIsNotNone(
            requester_address,
            f"Peer A failed to punch Peer {source_peer.peer_id}: "
            f"{self.peer_a.last_error}",
        )
        self.assertIsNotNone(
            result.get("address"),
            f"Peer {source_peer.peer_id} failed to punch Peer A: "
            f"{source_peer.last_error}",
        )

        self.log(
            f"Hole punch established: Peer A <-> Peer {source_peer.peer_id}"
        )
        return requester_address

    def _start_source(self, peer_id, files_directory):
        peer = {
            PEER_B_ID: self.peer_b,
            PEER_C_ID: self.peer_c,
        }[peer_id]

        files_directory = Path(files_directory).resolve()
        self.peer_id_by_directory[files_directory] = peer_id

        peer.start_chunk_service(
            {self.file_id: FILE_NAME},
            files_directory,
        )
        self.log(f"Started chunk service for Peer {peer_id} from {files_directory}")

    def _prepare_logged_plan(self, da_client, file_id, target_peer_id):
        plan = self.original_prepare_download(
            da_client,
            file_id,
            target_peer_id,
        )

        available_sources = set(plan["piece_sources"].values())
        self.assertTrue(
            {PEER_B_ID, PEER_C_ID} <= available_sources,
            f"Expected both source peers in FILE_INFO, got {available_sources}",
        )

        piece_ids = sorted(plan["piece_sources"])
        plan["piece_sources"] = {
            piece_id: (PEER_B_ID if index % 2 == 0 else PEER_C_ID)
            for index, piece_id in enumerate(piece_ids)
        }

        self.log("Initial piece assignment:")
        for piece_id, source_peer_id in plan["piece_sources"].items():
            self.log(f"  Piece {piece_id} -> Peer {source_peer_id}")

        self.log(
            "This is the initial source ordering; the scheduler may assign "
            "a pending piece to whichever source becomes free."
        )
        return plan

    def _make_logging_callback(self, output_file, file_size, next_request_queue):
        callback = self.original_make_on_chunk(
            output_file,
            file_size,
            next_request_queue,
        )

        def on_chunk(peer_id, piece_id, data):
            callback(peer_id, piece_id, data)
            self.log(
                f"RECEIVED and wrote piece {piece_id} from Peer {peer_id} "
                f"({len(data)} bytes)"
            )

        return on_chunk

    def _counting_send_handler(
        self,
        original_handler,
        sock,
        request,
        file_names_by_id,
        files_directory,
    ):
        bytes_sent = original_handler(
            sock,
            request,
            file_names_by_id,
            files_directory,
        )

        peer_id = self.peer_id_by_directory[Path(files_directory).resolve()]
        with self.sent_lock:
            self.sent_bytes[peer_id] += bytes_sent
            total = self.sent_bytes[peer_id]

        self.log(
            f"SENT piece {request['piece_id']} from Peer {peer_id}: "
            f"{bytes_sent} bytes (total from Peer {peer_id}: {total})"
        )
        return bytes_sent

    def _paced_send_chunk(self, sock, destination, piece_id, data):
        peer_id = self.peer_id_by_socket[sock]
        delay = 0.00005 if peer_id == PEER_B_ID else 0.00015

        for packet in split_chunk(piece_id, data):
            sent = sock.sendto(packet, destination)
            if sent != len(packet):
                raise OSError("UDP socket did not send the complete packet")
            time.sleep(delay)

    def _wait_for_all_source_sends(self, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.sent_lock:
                total = sum(self.sent_bytes.values())
            if total >= self.file_size:
                return
            time.sleep(0.01)

        self.fail(
            f"Source senders reported {sum(self.sent_bytes.values())} bytes; "
            f"expected at least {self.file_size}"
        )

    def _run_download(self, piece_timeout=15.0):
        self.original_prepare_download = download.prepare_download
        self.original_make_on_chunk = download.make_on_chunk
        original_send_handler = peer_client.handle_send_chunk

        with (
            patch(
                "download.prepare_download",
                side_effect=self._prepare_logged_plan,
            ),
            patch(
                "download.make_on_chunk",
                side_effect=self._make_logging_callback,
            ),
            patch(
                "peer_client.handle_send_chunk",
                side_effect=lambda *args: self._counting_send_handler(
                    original_send_handler,
                    *args,
                ),
            ),
            patch(
                "chunk_source.send_chunk",
                side_effect=self._paced_send_chunk,
            ),
        ):
            return download.download_file(
                peer=self.peer_a,
                file_id=self.file_id,
                output_path=OUTPUT_PATH,
                source_addresses=self.source_addresses,
                piece_timeout=piece_timeout,
                da_request_timeout=5.0,
                max_attempts_per_peer=1,
            )

    def _log_hashes(self):
        received_hash = hashlib.sha256(OUTPUT_PATH.read_bytes()).hexdigest()
        self.log(f"Expected SHA-256 prefix: {self.expected_hash[:5]}")
        self.log(f"Received SHA-256 prefix: {received_hash[:5]}")
        return received_hash

    def test_1_successful_transfer_with_faster_peer_b(self):
        self.log("TEST 1: successful transfer with Peer B faster than Peer C.")
        self._start_source(PEER_B_ID, PEER_B_DIR)
        self._start_source(PEER_C_ID, PEER_C_DIR)

        result = self._run_download()
        self._wait_for_all_source_sends()

        self.assertEqual(result, OUTPUT_PATH)
        self.assertEqual(OUTPUT_PATH.read_bytes(), self.expected_data)
        received_hash = self._log_hashes()
        self.assertEqual(received_hash, self.expected_hash)

        b_bytes = self.sent_bytes[PEER_B_ID]
        c_bytes = self.sent_bytes[PEER_C_ID]
        self.log(f"Peer B transferred: {b_bytes} bytes")
        self.log(f"Peer C transferred: {c_bytes} bytes")

        target_b = min(6 * CHUNK_SIZE, self.file_size)
        target_c = self.file_size - target_b
        self.assertLessEqual(
            abs(b_bytes - target_b),
            CHUNK_SIZE,
            f"Peer B transfer was not near 6 MiB: {b_bytes} bytes",
        )
        self.assertLessEqual(
            abs(c_bytes - target_c),
            CHUNK_SIZE,
            f"Peer C transfer was not near the remaining ~2 MiB: {c_bytes} bytes",
        )

    def test_2_peer_c_timeout_and_retry_through_peer_b(self):
        self.log("TEST 2: Peer C does not serve chunks and should time out.")
        self._start_source(PEER_B_ID, PEER_B_DIR)
        self.log("Peer C's chunk service is intentionally not started.")

        result = self._run_download(piece_timeout=2.0)
        self._wait_for_all_source_sends()

        self.assertEqual(result, OUTPUT_PATH)
        self.assertEqual(OUTPUT_PATH.read_bytes(), self.expected_data)
        self.assertEqual(self.sent_bytes[PEER_C_ID], 0)
        self.assertEqual(self.sent_bytes[PEER_B_ID], self.file_size)

        received_hash = self._log_hashes()
        self.assertEqual(received_hash, self.expected_hash)

    def test_3_corrupted_peer_c_piece_fails_hash_validation(self):
        self.log("TEST 3: Peer C serves intentionally corrupted file data.")
        self._start_source(PEER_B_ID, PEER_B_DIR)

        damaged_data = bytearray(self.expected_data)
        for offset in range(0, len(damaged_data), CHUNK_SIZE):
            damaged_data[offset] ^= 0xFF

        with tempfile.TemporaryDirectory() as temp_dir:
            corrupted_directory = Path(temp_dir)
            (corrupted_directory / FILE_NAME).write_bytes(damaged_data)
            self._start_source(PEER_C_ID, corrupted_directory)

            with self.assertRaisesRegex(
                ValueError,
                "SHA-256 does not match FILE_INFO",
            ):
                self._run_download()

            self._wait_for_all_source_sends()
            self.assertGreater(self.sent_bytes[PEER_C_ID], 0)

            received_hash = self._log_hashes()
            self.assertNotEqual(received_hash, self.expected_hash)


if __name__ == "__main__":
    unittest.main(verbosity=2)