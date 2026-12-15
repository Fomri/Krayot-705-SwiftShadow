import queue
import socket
import threading
import time
import unittest
from unittest.mock import patch

from chunk_client import ChunkReceiver
from chunk_protocol import split_chunk
from chunk_requester import run_requests


class FakeReceiver:
    def __init__(self):
        self._lock = threading.Lock()
        self.chunks = {}
        self.source_of = {}
        self.excluded_sources = set()

    def complete(self, piece_id, peer_id):
        with self._lock:
            self.chunks[piece_id] = f"piece-{piece_id}".encode()
            self.source_of[piece_id] = peer_id

    def exclude_source(self, peer_id):
        with self._lock:
            self.excluded_sources.add(peer_id)


def accepted_response(da_client, file_id, piece_id, source_peer_id, timeout):
    return {
        "action": "CHUNK_REQUESTED",
        "status": "SUCCESS",
        "piece_id": piece_id,
        "source_peer_id": source_peer_id,
    }


class ChunkRequesterTest(unittest.TestCase):
    def start_requester(
        self,
        piece_sources,
        receiver,
        next_request_queue,
        piece_timeout=1.0,
    ):
        result = {}
        errors = []
        finished = threading.Event()

        def run():
            try:
                result["value"] = run_requests(
                    da_client=object(),
                    file_id=7,
                    piece_sources=piece_sources,
                    next_request_queue=next_request_queue,
                    receiver=receiver,
                    piece_timeout=piece_timeout,
                    da_request_timeout=0.1,
                    max_attempts_per_peer=1,
                )
            except Exception as error:
                errors.append(error)
            finally:
                finished.set()

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return thread, result, errors, finished

    def wait_for_call_count(self, mock, count, timeout=2.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if mock.call_count >= count:
                return
            time.sleep(0.01)

        self.fail(f"Expected {count} DA request(s), got {mock.call_count}")

    @staticmethod
    def requested_pairs(mock):
        return [
            (call.args[2], call.args[3])
            for call in mock.call_args_list
        ]

    def test_peer_gets_next_piece_only_after_its_previous_piece_finishes(self):
        receiver = FakeReceiver()
        next_request_queue = queue.Queue()
        piece_sources = {
            0: 11,
            1: 22,
            2: 33,
            3: 11,
        }

        with patch(
            "chunk_requester.request_chunk",
            side_effect=accepted_response,
        ) as request_mock:
            thread, result, errors, finished = self.start_requester(
                piece_sources,
                receiver,
                next_request_queue,
            )

            try:
                self.wait_for_call_count(request_mock, 3)
                self.assertEqual(
                    self.requested_pairs(request_mock),
                    [(0, 11), (1, 22), (2, 33)],
                )
                print(
                    "Initial assignments:",
                    self.requested_pairs(request_mock),
                    flush=True,
                )

                receiver.complete(0, 11)
                next_request_queue.put(11)

                self.wait_for_call_count(request_mock, 4)
                self.assertEqual(
                    self.requested_pairs(request_mock)[3],
                    (3, 11),
                )
                print(
                    "Peer 11 received its next piece after completing piece 0",
                    flush=True,
                )

                receiver.complete(1, 22)
                receiver.complete(2, 33)
                receiver.complete(3, 11)

                self.assertTrue(finished.wait(timeout=2))
                self.assertFalse(errors, errors)
                self.assertEqual(result["value"][0], True)
                print("PASS: all pieces completed", flush=True)
            finally:
                if thread.is_alive():
                    thread.join(timeout=2)

    def test_timed_out_peer_is_excluded_and_retry_waits_for_free_peer(self):
        receiver = FakeReceiver()
        next_request_queue = queue.Queue()
        piece_sources = {
            0: 11,
            1: 22,
            2: 11,
        }
        second_ack_ready = threading.Event()

        def delayed_ack(da_client, file_id, piece_id, source_peer_id, timeout):
            if piece_id == 1:
                time.sleep(1.0)
                second_ack_ready.set()

            return accepted_response(
                da_client,
                file_id,
                piece_id,
                source_peer_id,
                timeout,
            )

        with patch(
            "chunk_requester.request_chunk",
            side_effect=delayed_ack,
        ) as request_mock:
            thread, result, errors, finished = self.start_requester(
                piece_sources,
                receiver,
                next_request_queue,
                piece_timeout=2.0,
            )

            try:
                self.wait_for_call_count(request_mock, 2)
                self.assertTrue(second_ack_ready.wait(timeout=2))
                self.assertEqual(
                    self.requested_pairs(request_mock),
                    [(0, 11), (1, 22)],
                )

                deadline = time.monotonic() + 3
                while (
                    11 not in receiver.excluded_sources
                    and time.monotonic() < deadline
                ):
                    time.sleep(0.01)

                self.assertIn(11, receiver.excluded_sources)
                self.assertNotIn(22, receiver.excluded_sources)
                self.assertEqual(request_mock.call_count, 2)

                print(
                    "Peer 11 timed out; peer 22 is still busy",
                    flush=True,
                )

                receiver.complete(1, 22)
                next_request_queue.put(22)

                self.wait_for_call_count(request_mock, 3)
                self.assertEqual(
                    self.requested_pairs(request_mock)[2],
                    (0, 22),
                )
                print(
                    "Peer 22 received the missing piece after finishing piece 1",
                    flush=True,
                )

                receiver.complete(0, 22)
                next_request_queue.put(22)

                self.wait_for_call_count(request_mock, 4)
                self.assertEqual(
                    self.requested_pairs(request_mock)[3],
                    (2, 22),
                )

                receiver.complete(2, 22)
                self.assertTrue(finished.wait(timeout=2))
                self.assertFalse(errors, errors)
                self.assertEqual(result["value"][0], True)
                print("PASS: retry and remaining piece completed", flush=True)
            finally:
                if thread.is_alive():
                    thread.join(timeout=2)

    def test_da_error_does_not_exclude_source(self):
        receiver = FakeReceiver()
        next_request_queue = queue.Queue()

        with patch(
            "chunk_requester.request_chunk",
            return_value={
                "action": "ERROR",
                "message": "Test DA error",
            },
        ):
            with self.assertRaisesRegex(RuntimeError, "Test DA error"):
                run_requests(
                    da_client=object(),
                    file_id=7,
                    piece_sources={0: 11},
                    next_request_queue=next_request_queue,
                    receiver=receiver,
                    piece_timeout=1,
                    da_request_timeout=0.1,
                    max_attempts_per_peer=1,
                )

        self.assertNotIn(11, receiver.excluded_sources)
        print("PASS: DA error did not mark the source as failed", flush=True)

    def test_chunk_receiver_ignores_excluded_source_packets(self):
        receiving_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiving_socket.bind(("127.0.0.1", 0))

        sending_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sending_socket.bind(("127.0.0.1", 0))

        receiver = ChunkReceiver()
        peer_id = 41

        try:
            receiver.add_source(
                peer_id,
                receiving_socket,
                expected_address=sending_socket.getsockname(),
            )
            receiver.exclude_source(peer_id)

            packet = split_chunk(0, b"late piece")[0]
            sending_socket.sendto(packet, receiving_socket.getsockname())

            self.assertFalse(receiver.wait_for([0], timeout=0.4))
            self.assertNotIn(0, receiver.chunks)
            print(
                "PASS: receiver ignored a late UDP packet from excluded peer",
                flush=True,
            )
        finally:
            receiver.stop()
            receiving_socket.close()
            sending_socket.close()

    def test_piece_is_not_completed_until_callback_finishes(self):
        receiving_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiving_socket.bind(("127.0.0.1", 0))

        sending_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sending_socket.bind(("127.0.0.1", 0))

        callback_started = threading.Event()
        allow_callback_to_finish = threading.Event()

        def slow_callback(peer_id, piece_id, data):
            callback_started.set()
            allow_callback_to_finish.wait(timeout=2)

        receiver = ChunkReceiver(on_chunk=slow_callback)

        try:
            receiver.add_source(
                41,
                receiving_socket,
                expected_address=sending_socket.getsockname(),
            )

            sending_socket.sendto(
                split_chunk(0, b"local test piece")[0],
                receiving_socket.getsockname(),
            )

            self.assertTrue(callback_started.wait(timeout=2))

            with receiver._lock:
                self.assertNotIn(0, receiver.chunks)

            allow_callback_to_finish.set()

            self.assertTrue(receiver.wait_for([0], timeout=2))
            self.assertEqual(receiver.chunks[0], b"local test piece")
        finally:
            allow_callback_to_finish.set()
            receiver.stop()
            receiving_socket.close()
            sending_socket.close()

    def test_shared_socket_routes_packets_from_multiple_sources(self):
        receiving_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiving_socket.bind(("127.0.0.1", 0))

        first_sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        first_sender.bind(("127.0.0.1", 0))

        second_sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        second_sender.bind(("127.0.0.1", 0))

        receiver = ChunkReceiver()

        try:
            receiver.add_sources(
                receiving_socket,
                {
                    11: first_sender.getsockname(),
                    22: second_sender.getsockname(),
                },
            )

            first_sender.sendto(
                split_chunk(0, b"piece from peer 11")[0],
                receiving_socket.getsockname(),
            )
            second_sender.sendto(
                split_chunk(1, b"piece from peer 22")[0],
                receiving_socket.getsockname(),
            )

            self.assertTrue(receiver.wait_for([0, 1], timeout=2))
            self.assertEqual(receiver.chunks[0], b"piece from peer 11")
            self.assertEqual(receiver.chunks[1], b"piece from peer 22")
            self.assertEqual(receiver.source_of[0], 11)
            self.assertEqual(receiver.source_of[1], 22)
        finally:
            receiver.stop()
            receiving_socket.close()
            first_sender.close()
            second_sender.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)