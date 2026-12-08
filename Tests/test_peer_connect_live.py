import unittest

from peer_client import PeerClient


class PeerConnectLiveTest(unittest.TestCase):
    def test_connects_to_live_da(self):
        peer = PeerClient()

        try:
            print("Discovering public address with Google STUN...", flush=True)
            address = peer.register(timeout=10)

            self.assertIsNotNone(address, peer.last_error or "CONNECT failed")
            self.assertIsInstance(peer.peer_id, int)
            self.assertGreater(peer.peer_id, 0)

            print(f"STUN public address: {address}", flush=True)
            print(f"DA assigned peer_id: {peer.peer_id}", flush=True)
        finally:
            print("Closing Peer connection...", flush=True)
            peer.close()

        print("PASS: live STUN discovery and DA CONNECT succeeded", flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)