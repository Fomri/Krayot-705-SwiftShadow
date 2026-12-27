import threading
import unittest
from collections import deque

from da_websocket import DAWebSocketClient


class DAMessageRoutingTest(unittest.TestCase):
    def make_client(self, messages):
        client = DAWebSocketClient.__new__(DAWebSocketClient)
        client._messages = deque(messages)
        client._message_condition = threading.Condition()
        client._closed = threading.Event()
        return client

    def test_receive_keeps_unmatched_messages_queued(self):
        punch_start = {
            "action": "PUNCH_START",
            "peer_id": 7,
            "peer_ip": "203.0.113.7",
            "peer_port": 41000,
        }
        file_info = {
            "action": "FILE_INFO",
            "status": "SUCCESS",
            "file_id": 3,
        }
        client = self.make_client([punch_start, file_info])

        received = client.receive(timeout=0, actions={"FILE_INFO"})

        self.assertEqual(received, file_info)
        self.assertEqual(list(client._messages), [punch_start])

        print("Selected FILE_INFO:", received, flush=True)
        print("Kept PUNCH_START queued:", list(client._messages), flush=True)

    def test_receive_matches_response_predicate(self):
        first = {"action": "CHUNK_REQUESTED", "piece_id": 1}
        second = {"action": "CHUNK_REQUESTED", "piece_id": 2}
        client = self.make_client([first, second])

        received = client.receive(
            timeout=0,
            actions={"CHUNK_REQUESTED"},
            predicate=lambda message: message.get("piece_id") == 2,
        )

        self.assertEqual(received, second)
        self.assertEqual(list(client._messages), [first])


    def test_error_stays_queued_for_unrelated_action(self):
        error = {"action": "ERROR", "message": "Test error"}
        client = self.make_client([error])

        self.assertIsNone(
            client.receive(timeout=0, actions={"SEND_CHUNK"})
        )
        self.assertEqual(list(client._messages), [error])
        self.assertEqual(
            client.receive(timeout=0, actions={"ERROR"}),
            error,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)