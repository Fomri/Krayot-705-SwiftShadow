import json
import time
import unittest

from peer_client import PeerClient


# Use "responder" on the device that waits for the connection.
# Use "initiator" on the device that starts the connection.
ROLE = "responder"

# On the initiator device, set this to the responder's peer_id.
TARGET_PEER_ID = None

PUNCH_TIMEOUT = 60
MESSAGE_TIMEOUT = 15


def receive_expected_text(peer, expected, timeout):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        data, sender = peer.receive_data(timeout=remaining)

        if data is None:
            continue

        try:
            message = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            message = None

        if isinstance(message, dict) and message.get("action") in {
            "PUNCH",
            "PUNCH_ACK",
            "KEEPALIVE",
        }:
            continue

        if data != expected:
            raise AssertionError(
                f"Expected {expected!r}, received {data!r} from {sender}"
            )

        return sender

    raise TimeoutError(f"Timed out waiting for {expected!r}")


class LiveHolePunchTest(unittest.TestCase):
    def test_hole_punch_and_exchange_text(self):
        if ROLE not in {"responder", "initiator"}:
            self.fail("ROLE must be 'responder' or 'initiator'")

        if ROLE == "initiator":
            if (
                isinstance(TARGET_PEER_ID, bool)
                or not isinstance(TARGET_PEER_ID, int)
                or TARGET_PEER_ID <= 0
            ):
                self.fail(
                    "Set TARGET_PEER_ID to the responder's peer_id "
                    "on the initiator device"
                )

        peer = PeerClient()

        try:
            print(f"Role: {ROLE}", flush=True)
            print("Connecting to Google STUN and the live DA...", flush=True)

            public_address = peer.register(timeout=15)
            self.assertIsNotNone(
                public_address,
                peer.last_error or "Could not register with the DA",
            )

            print(f"Peer ID: {peer.peer_id}", flush=True)
            print(f"STUN public address: {public_address}", flush=True)

            if ROLE == "responder":
                print(
                    "Waiting for the initiator's PUNCH_REQUEST...",
                    flush=True,
                )
                remote_address = peer.wait_for_punch(
                    timeout=PUNCH_TIMEOUT
                )
            else:
                print(
                    f"Requesting a punch to peer {TARGET_PEER_ID}...",
                    flush=True,
                )
                remote_address = peer.request_punch(
                    target_peer_id=TARGET_PEER_ID,
                    timeout=PUNCH_TIMEOUT,
                )

            self.assertIsNotNone(
                remote_address,
                peer.last_error or "UDP hole punching failed",
            )
            print(
                f"Hole punching succeeded; remote address: {remote_address}",
                flush=True,
            )

            if ROLE == "responder":
                print("Waiting for UDP message: hello", flush=True)
                sender = receive_expected_text(
                    peer,
                    b"hello",
                    MESSAGE_TIMEOUT,
                )
                print(f"Received hello from {sender}", flush=True)

                print("Sending UDP message: hello back", flush=True)
                peer.send_data(remote_address, b"hello back")
            else:
                print("Sending UDP message: hello", flush=True)
                peer.send_data(remote_address, b"hello")

                print("Waiting for UDP message: hello back", flush=True)
                sender = receive_expected_text(
                    peer,
                    b"hello back",
                    MESSAGE_TIMEOUT,
                )
                print(f"Received hello back from {sender}", flush=True)

            print(
                "PASS: UDP hole punching and direct text exchange succeeded",
                flush=True,
            )
        finally:
            print("Closing Peer connection...", flush=True)
            peer.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)