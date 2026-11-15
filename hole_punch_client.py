"""
Client side of the UDP hole punching mechanism.
Used by every peer: holders, middlemen and the target.
The protocol is described at the top of stun_server.py.

Usage:
    client = HolePunchClient(peer_id=5, da_address=("84.1.2.3", 5001))
    client.register()      # asks Google STUN for our public address and reports it to the DA

    # side that starts the connection:
    peer_address = client.request_punch(target_peer_id=8)
    # side that waits for the other one (it registered earlier):
    peer_address = client.wait_for_punch()

    # peer_address is None if it failed (client.last_error says why)
    client.send_data(peer_address, b"hello")
    data, sender = client.receive_data(timeout=3)

    stop = client.start_keepalive(peer_address)     # keeps the hole open
    ...
    stop.set()
"""

import json
import socket
import threading
import time

from google_stun import GOOGLE_STUN_SERVERS, discover_public_address

PUNCH_INTERVAL = 0.5        # seconds between punch packets
LINGER_SECONDS = 1.0        # keep answering after success, see _punch
KEEPALIVE_INTERVAL = 20.0   # seconds between keep-alive packets
MAX_PACKET_SIZE = 4096


class HolePunchClient:
    def __init__(self, peer_id, da_address, host="0.0.0.0", local_port=0):
        self.peer_id = peer_id
        self.da_address = da_address
        self.last_error = None
        self.public_address = None

        # ONE socket for Google STUN, the DA and the other peer.
        # See the note in stun_server.py.
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, local_port))


    def _send(self, message, address):
        try:
            self.sock.sendto(json.dumps(message).encode(), address)
        except OSError as e:
            self.last_error = f"Could not send to {address}: {e}"

    def _receive_message(self, deadline):
        """
        Waits for a valid JSON object until 'deadline'.
        Returns (message, sender address), or (None, None) on timeout.
        Packets that are not valid JSON are ignored.
        """
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None, None
            self.sock.settimeout(remaining)
            try:
                data, address = self.sock.recvfrom(MAX_PACKET_SIZE)
            except socket.timeout:
                return None, None
            except OSError:
                # Windows raises ConnectionResetError after sending to a closed
                # port. It is not a real problem, keep waiting.
                continue
            try:
                message = json.loads(data.decode())
            except (UnicodeDecodeError, ValueError):
                continue
            if isinstance(message, dict):
                return message, address


    def register(self, timeout=3.0, attempts=3, stun_servers=None):
        """
        1. Asks Google STUN (or the given servers) for our public address.
        2. Reports it to the DA with STUN_REGISTER.
        Returns our public (ip, port), or None (see last_error).
        Can be called again to refresh the address.
        """
        self.last_error = None
        address = discover_public_address(self.sock, stun_servers or GOOGLE_STUN_SERVERS)
        if address is None:
            self.last_error = "Could not discover the public address with STUN"
            return None

        request = {"action": "STUN_REGISTER", "peer_id": self.peer_id,
                   "public_ip": address[0], "public_port": address[1]}
        # UDP packets can get lost, so it tries several times
        for _ in range(attempts):
            self._send(request, self.da_address)
            deadline = time.monotonic() + timeout
            while True:
                message, sender = self._receive_message(deadline)
                if message is None:
                    break           # timeout, try again
                if sender != self.da_address or message.get("action") != "STUN_REGISTER":
                    continue
                if message.get("status") == "SUCCESS":
                    self.public_address = (message["public_ip"], message["public_port"])
                    return self.public_address
                self.last_error = message.get("message", "Registration failed")
                return None
        self.last_error = "The DA did not answer"
        return None

    def request_punch(self, target_peer_id, timeout=10.0):
        """
        Asks the DA to connect us with target_peer_id and punches the hole.
        Returns the target's public address, or None.
        """
        self.last_error = None
        self._send({"action": "PUNCH_REQUEST", "peer_id": self.peer_id,
                    "target_peer_id": target_peer_id}, self.da_address)
        return self.wait_for_punch(timeout)

    def wait_for_punch(self, timeout=10.0):
        """
        Waits for PUNCH_START from the DA and then punches the hole.
        Used by the side that did not send the request, and by request_punch.
        Returns the other peer's public address, or None.
        """
        deadline = time.monotonic() + timeout
        while True:
            message, address = self._receive_message(deadline)
            if message is None:
                self.last_error = self.last_error or "Timed out waiting for PUNCH_START"
                return None
            if address != self.da_address:
                continue        # an early punch packet of the other peer, it will repeat
            if message.get("status") == "ERROR":
                self.last_error = message.get("message", "Error from the DA")
                return None
            if message.get("action") == "PUNCH_START":
                ip, port = message.get("peer_ip"), message.get("peer_port")
                if not isinstance(ip, str) or not isinstance(port, int):
                    self.last_error = "Invalid PUNCH_START from the DA"
                    return None
                return self._punch((ip, port), deadline)


    def _punch(self, peer_address, deadline):
        """
        Sends PUNCH packets to the other peer every PUNCH_INTERVAL seconds and
        answers its PUNCH packets with PUNCH_ACK. Success = we received a PUNCH_ACK,
        which means our packet reached the other side AND its answer reached us.
        """
        next_send = 0
        while time.monotonic() < deadline:
            now = time.monotonic()
            if now >= next_send:
                self._send({"action": "PUNCH", "peer_id": self.peer_id}, peer_address)
                next_send = now + PUNCH_INTERVAL

            message, address = self._receive_message(min(next_send, deadline))
            if message is None or address != peer_address:
                continue
            if message.get("action") == "PUNCH":
                self._send({"action": "PUNCH_ACK", "peer_id": self.peer_id}, peer_address)
            elif message.get("action") == "PUNCH_ACK":
                self._linger(peer_address)
                return peer_address

        self.last_error = f"Hole punching to {peer_address} timed out"
        return None

    def _linger(self, peer_address):
        """
        We succeeded, but the other side may still be waiting for an answer to its
        own PUNCH packet. Keep answering for a moment so it succeeds too.
        """
        end = time.monotonic() + LINGER_SECONDS
        while True:
            message, address = self._receive_message(end)
            if message is None:
                return
            if address == peer_address and message.get("action") == "PUNCH":
                self._send({"action": "PUNCH_ACK", "peer_id": self.peer_id}, peer_address)


    def send_data(self, address, payload):
        """Sends raw bytes to an address (after a successful punch)."""
        try:
            self.sock.sendto(payload, address)
        except OSError as e:
            self.last_error = f"Could not send to {address}: {e}"

    def receive_data(self, timeout=3.0):
        """
        Returns (bytes, sender address), or (None, None) on timeout.
        KEEPALIVE packets of the other side are skipped.
        """
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None, None
            self.sock.settimeout(remaining)
            try:
                data, address = self.sock.recvfrom(MAX_PACKET_SIZE)
            except socket.timeout:
                return None, None
            except OSError:
                continue
            try:
                if json.loads(data.decode("utf-8")).get("action") == "KEEPALIVE":
                    continue
            except (UnicodeDecodeError, ValueError, AttributeError):
                pass        # not JSON, so it is real data
            return data, address

    def start_keepalive(self, peer_address, interval=KEEPALIVE_INTERVAL):
        """
        Sends a tiny KEEPALIVE packet to peer_address every 'interval' seconds, so
        the router does not close the hole when no data is sent.
        Runs in a background thread. Call .set() on the returned Event to stop it.
        """
        stop = threading.Event()

        def loop():
            while not stop.wait(interval):
                self._send({"action": "KEEPALIVE", "peer_id": self.peer_id}, peer_address)

        threading.Thread(target=loop, daemon=True).start()
        return stop

    def close(self):
        self.sock.close()