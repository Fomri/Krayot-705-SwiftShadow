import unittest

from chunk_client import request_chunk, request_file_info


class FakeDAClient:
    def __init__(self, response):
        self.response = response
        self.message = None
        self.timeout = None
        self.actions = None
        self.predicate = None

    def request(self, message, timeout=None, actions=None, predicate=None):
        self.message = message
        self.timeout = timeout
        self.actions = actions
        self.predicate = predicate
        return self.response


class ChunkDAWebSocketTest(unittest.TestCase):
    def test_file_info_uses_websocket_request(self):
        response = {
            "action": "FILE_INFO",
            "status": "SUCCESS",
            "file_id": 12,
            "file_size": 100,
            "file_hash": "test-hash",
            "peers": [{"peer_id": 41}],
        }
        da = FakeDAClient(response)

        actual = request_file_info(da, file_id=12, timeout=4)

        self.assertEqual(actual, response)
        self.assertEqual(
            da.message,
            {"action": "FILE_INFO", "file_id": 12},
        )
        self.assertEqual(da.actions, {"FILE_INFO", "ERROR"})
        self.assertTrue(da.predicate(response))
        print("Sent FILE_INFO:", da.message, flush=True)
        print("Received FILE_INFO:", actual, flush=True)

    def test_chunk_request_uses_websocket_identity(self):
        response = {
            "action": "CHUNK_REQUESTED",
            "status": "SUCCESS",
            "piece_id": 5,
            "source_peer_id": 9,
        }
        da = FakeDAClient(response)

        actual = request_chunk(
            da,
            file_id=3,
            piece_id=5,
            source_peer_id=9,
        )

        self.assertEqual(actual, response)
        self.assertEqual(
            da.message,
            {
                "action": "REQUEST_CHUNK",
                "file_id": 3,
                "piece_id": 5,
                "source_peer_id": 9,
            },
        )
        self.assertNotIn("peer_id", da.message)
        self.assertEqual(da.actions, {"CHUNK_REQUESTED", "ERROR"})
        self.assertTrue(da.predicate(response))
        print("Sent REQUEST_CHUNK:", da.message, flush=True)
        print("Received CHUNK_REQUESTED:", actual, flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)

