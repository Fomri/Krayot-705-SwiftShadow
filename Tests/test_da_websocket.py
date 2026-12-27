import json
import time
import unittest

import da_websocket
import websocket

from da_websocket import DAWebSocketClient


DA_URL = "wss://swiftshadow-da.fomri2009.workers.dev/ws"


class DAWebSocketTest(unittest.TestCase):
    def test_ping_receives_pong(self):
        started = time.perf_counter()
        print(f"Connecting to {DA_URL}", flush=True)

        da = DAWebSocketClient(DA_URL)
        connected = time.perf_counter()
        print(f"Connected in {connected - started:.3f}s", flush=True)

        try:
            request = {"action": "PING"}
            print("Sending:", json.dumps(request), flush=True)
            da.send(request)

            print("Waiting for response...", flush=True)
            response = da.receive(timeout=5)
            received = time.perf_counter()

            print(
                f"Response received in {received - connected:.3f}s:",
                json.dumps(response, indent=2),
                flush=True,
            )

            self.assertIsNotNone(response, "Timed out waiting for the DA")
            self.assertEqual(response.get("action"), "PONG", response)
        finally:
            print("Closing WebSocket...", flush=True)
            da.close()
            closed = time.perf_counter()
            print(f"Closed in {closed - received:.3f}s", flush=True)

        print(f"Total test time: {closed - started:.3f}s", flush=True)
        print("PASS: DA answered PING with PONG", flush=True)
        print(f"DA module: {da_websocket.__file__}", flush=True)
        print(
            f"websocket module: {websocket.__file__}; "
            f"version={getattr(websocket, '__version__', 'unknown')}",
            flush=True,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)