import hashlib
import unittest
import uuid

from chunk_client import request_chunk, request_file_info
from peer_client import PeerClient


class ChunkDALiveTest(unittest.TestCase):
    def test_file_info_and_chunk_request_with_live_da(self):
        payload = uuid.uuid4().bytes
        file_name = f"da-live-{uuid.uuid4().hex}.bin"

        source = PeerClient(
            files=[{
                "file_name": file_name,
                "file_size": len(payload),
                "file_hash": hashlib.sha256(payload).hexdigest(),
            }]
        )
        requester = PeerClient()

        try:
            print("Connecting source Peer to live DA...", flush=True)
            source_address = source.register(timeout=10)
            self.assertIsNotNone(source_address, source.last_error)
            self.assertIsNotNone(source.da)

            print("Connecting requester Peer to live DA...", flush=True)
            requester_address = requester.register(timeout=10)
            self.assertIsNotNone(requester_address, requester.last_error)
            self.assertIsNotNone(requester.da)

            file_entry = next(
                (
                    item
                    for item in source.file_catalog
                    if item.get("file_name") == file_name
                ),
                None,
            )
            self.assertIsNotNone(file_entry, "CONNECT did not return the test file")
            file_id = file_entry["file_id"]

            file_info_request = {
                "action": "FILE_INFO",
                "file_id": file_id,
            }
            print("Sending FILE_INFO:", file_info_request, flush=True)
            file_info = request_file_info(
                requester.da,
                file_id,
                timeout=10,
            )
            print("Received FILE_INFO:", file_info, flush=True)

            self.assertIsNotNone(file_info)
            self.assertEqual(file_info.get("status"), "SUCCESS")
            self.assertEqual(file_info.get("file_name"), file_name)
            self.assertIn(
                {"peer_id": source.peer_id},
                file_info.get("peers", []),
            )

            chunk_request = {
                "action": "REQUEST_CHUNK",
                "file_id": file_id,
                "piece_id": 0,
                "source_peer_id": source.peer_id,
            }
            print("Sending REQUEST_CHUNK:", chunk_request, flush=True)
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
                actions={"SEND_CHUNK"},
            )
            print("Source received SEND_CHUNK:", send_chunk, flush=True)

            self.assertIsNotNone(send_chunk)
            self.assertEqual(send_chunk.get("file_id"), file_id)
            self.assertEqual(send_chunk.get("piece_id"), 0)
            self.assertEqual(send_chunk.get("start_byte"), 0)
            self.assertEqual(send_chunk.get("end_byte"), len(payload) - 1)
            self.assertEqual(
                send_chunk.get("destination_ip"),
                requester_address[0],
            )
            self.assertEqual(
                send_chunk.get("destination_port"),
                requester_address[1],
            )

            print("PASS: live DA routed file metadata and chunk request", flush=True)
        finally:
            requester.close()
            source.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)