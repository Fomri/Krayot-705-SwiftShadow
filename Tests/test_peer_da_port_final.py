import hashlib
import queue
import socket
import tempfile
import unittest
import uuid
from pathlib import Path

from chunk_client import request_chunk, request_file_info
from chunk_protocol import parse_packet
from peer_client import PeerClient


class QueuedDAClient:
    def __init__(self, messages):
        self._messages = queue.Queue()
        for message in messages:
            self._messages.put(message)

    def receive(self, timeout=None, actions=None, predicate=None):
        try:
            message = self._messages.get(timeout=timeout)
        except queue.Empty:
            return None

        if actions is not None and message.get("action") not in actions:
            raise AssertionError(
                f"Unexpected DA action: {message.get('action')}"
            )

        if predicate is not None and not predicate(message):
            raise AssertionError("DA message did not match the predicate")

        return message

    def close(self):
        pass


class PeerDAPortFinalTest(unittest.TestCase):
    def test_live_da_protocol_actions(self):
        payload = uuid.uuid4().bytes
        file_name = f"da-final-{uuid.uuid4().hex}.bin"

        source = PeerClient(
            files=[{
                "file_name": file_name,
                "file_size": len(payload),
                "file_hash": hashlib.sha256(payload).hexdigest(),
            }]
        )
        requester = PeerClient()

        try:
            print("Connecting source to live DA...", flush=True)
            source_address = source.register(timeout=10)
            self.assertIsNotNone(source_address, source.last_error)
            self.assertIsNotNone(source.da)

            print("Connecting requester to live DA...", flush=True)
            requester_address = requester.register(timeout=10)
            self.assertIsNotNone(requester_address, requester.last_error)
            self.assertIsNotNone(requester.da)

            file_entry = next(
                (
                    entry
                    for entry in source.file_catalog
                    if entry.get("file_name") == file_name
                ),
                None,
            )
            self.assertIsNotNone(file_entry, "CONNECT did not return the file")
            file_id = file_entry["file_id"]

            punch_request = {
                "action": "PUNCH_REQUEST",
                "peer_id": requester.peer_id,
                "target_peer_id": source.peer_id,
            }
            print("Sending PUNCH_REQUEST:", punch_request, flush=True)
            requester.da.send(punch_request)

            requester_start = requester.da.receive(
                timeout=10,
                actions={"PUNCH_START", "ERROR"},
            )
            source_start = source.da.receive(
                timeout=10,
                actions={"PUNCH_START", "ERROR"},
            )

            print("Requester received:", requester_start, flush=True)
            print("Source received:", source_start, flush=True)

            self.assertEqual(requester_start.get("action"), "PUNCH_START")
            self.assertEqual(source_start.get("action"), "PUNCH_START")
            self.assertEqual(requester_start.get("peer_id"), source.peer_id)
            self.assertEqual(source_start.get("peer_id"), requester.peer_id)
            self.assertEqual(
                (requester_start.get("peer_ip"), requester_start.get("peer_port")),
                source_address,
            )
            self.assertEqual(
                (source_start.get("peer_ip"), source_start.get("peer_port")),
                requester_address,
            )

            file_info = request_file_info(
                requester.da,
                file_id,
                timeout=10,
            )
            print("Received FILE_INFO:", file_info, flush=True)

            self.assertIsNotNone(file_info)
            self.assertEqual(file_info.get("status"), "SUCCESS")
            self.assertIn(
                {"peer_id": source.peer_id},
                file_info.get("peers", []),
            )

            chunk_ack = request_chunk(
                requester.da,
                file_id=file_id,
                piece_id=0,
                source_peer_id=source.peer_id,
                timeout=10,
            )
            print("Received CHUNK_REQUESTED:", chunk_ack, flush=True)

            self.assertIsNotNone(chunk_ack)
            self.assertEqual(chunk_ack.get("action"), "CHUNK_REQUESTED")
            self.assertEqual(chunk_ack.get("status"), "SUCCESS")

            send_chunk = source.da.receive(
                timeout=10,
                actions={"SEND_CHUNK", "ERROR"},
            )
            print("Source received:", send_chunk, flush=True)

            self.assertEqual(send_chunk.get("action"), "SEND_CHUNK")
            self.assertEqual(send_chunk.get("file_id"), file_id)
            self.assertEqual(send_chunk.get("piece_id"), 0)
            self.assertEqual(send_chunk.get("start_byte"), 0)
            self.assertEqual(send_chunk.get("end_byte"), len(payload) - 1)
            self.assertEqual(
                (
                    send_chunk.get("destination_ip"),
                    send_chunk.get("destination_port"),
                ),
                requester_address,
            )

            print("PASS: live DA actions routed to both Peers", flush=True)
        finally:
            try:
                requester.close()
            finally:
                source.close()

    def test_send_chunk_instruction_sends_udp_piece_locally(self):
        payload = b"hello from source"

        with tempfile.TemporaryDirectory() as temp_dir:
            Path(temp_dir, "shared.bin").write_bytes(payload)

            destination = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            destination.bind(("127.0.0.1", 0))
            destination.settimeout(2)

            peer = PeerClient(host="127.0.0.1")
            peer.da = QueuedDAClient([{
                "action": "SEND_CHUNK",
                "file_id": 17,
                "piece_id": 0,
                "start_byte": 0,
                "end_byte": len(payload) - 1,
                "destination_ip": "127.0.0.1",
                "destination_port": destination.getsockname()[1],
            }])

            try:
                peer.start_chunk_service(
                    {17: "shared.bin"},
                    temp_dir,
                )

                packet, _ = destination.recvfrom(2048)
                piece_id, fragment_index, fragment_count, received = (
                    parse_packet(packet)
                )

                self.assertEqual(piece_id, 0)
                self.assertEqual(fragment_index, 0)
                self.assertEqual(fragment_count, 1)
                self.assertEqual(received, payload)

                print("Received UDP payload:", received, flush=True)
                print("PASS: SEND_CHUNK produced a UDP fragment", flush=True)
            finally:
                try:
                    peer.close()
                finally:
                    destination.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)