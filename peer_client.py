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
import websocket

from chunk_source import handle_send_chunk
from da_websocket import DAProtocolError, DAWebSocketClient
from google_stun import GOOGLE_STUN_SERVERS, discover_public_address

DA_URL = "wss://swiftshadow-da.fomri2009.workers.dev/ws"

PUNCH_INTERVAL = 0.5        # seconds between punch packets
LINGER_SECONDS = 1.0        # keep answering after success, see _punch
KEEPALIVE_INTERVAL = 20.0   # seconds between keep-alive packets
MAX_PACKET_SIZE = 4096


class PeerClient:
    def __init__(
        self,
        peer_id=None,
        da_url=DA_URL,
        host="0.0.0.0",
        local_port=0,
        files=None,
    ):
        self.peer_id = peer_id
        self.da_url = da_url
        self.files = list(files) if files is not None else []
        self.da = None
        self.last_error = None
        self.public_address = None
        self.file_catalog = []

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, local_port))

        self._chunk_stop = None
        self._chunk_thread = None

        self.registration_status = None
        self.registration_failures = []
        self.registration_failures_count = 0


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


    def _close_da(self):
        da, self.da = self.da, None
        if da is not None:
            da.close()

    def register(self, timeout=10.0, stun_servers=None, files=None):
        self.registration_status = None
        self.registration_failures = []
        self.registration_failures_count = 0
        self.last_error = None
        self.public_address = None
        self._close_da()

        address = discover_public_address(
            self.sock,
            stun_servers or GOOGLE_STUN_SERVERS,
        )
        if address is None:
            self.last_error = "Could not discover the public address with STUN"
            return None

        file_list = self.files if files is None else files
        if not isinstance(file_list, list):
            raise TypeError("files must be a list")

        request = {
            "action": "CONNECT",
            "public_ip": address[0],
            "public_port": address[1],
            "files": file_list,
        }
        if self.peer_id is not None:
            request["peer_id"] = self.peer_id

        try:
            self.da = DAWebSocketClient(self.da_url)
            self.da.send(request)
            response = self.da.receive(
                timeout=timeout,
                actions={"CONNECT", "ERROR"},
            )
        except (
            websocket.WebSocketException,
            OSError,
            DAProtocolError,
        ) as error:
            self.last_error = f"DA WebSocket failed: {error}"
            self._close_da()
            return None

        if response is None:
            self.last_error = "The DA did not answer CONNECT"
            self._close_da()
            return None

        if response.get("action") != "CONNECT":
            self.last_error = response.get(
                "message",
                f"Unexpected DA response: {response.get('action')}",
            )
            self._close_da()
            return None

        if response.get("status") not in ("SUCCESS", "PARTIAL"):
            self.last_error = "The DA rejected CONNECT"
            self._close_da()
            return None

        peer_id = response.get("peer_id")
        if isinstance(peer_id, bool) or not isinstance(peer_id, int) or peer_id <= 0:
            self.last_error = "The DA returned an invalid peer_id"
            self._close_da()
            return None

        catalog = response.get("files")
        if not isinstance(catalog, list):
            self.last_error = "The DA returned an invalid file catalog"
            self._close_da()
            return None

        failures = response.get("failures", [])
        if (
            not isinstance(failures, list)
            or any(not isinstance(name, str) or not name for name in failures)
        ):
            self.last_error = "The DA returned an invalid failures list"
            self._close_da()
            return None

        failure_count = response.get("failures_count", len(failures))
        if (
            isinstance(failure_count, bool)
            or not isinstance(failure_count, int)
            or failure_count < 0
            or failure_count != len(failures)
        ):
            self.last_error = "The DA returned an invalid failures_count"
            self._close_da()
            return None

        if response["status"] == "PARTIAL" and failure_count == 0:
            self.last_error = "The DA returned PARTIAL without any failed files"
            self._close_da()
            return None

        self.peer_id = peer_id
        self.public_address = address
        self.file_catalog = catalog
        self.registration_status = response["status"]
        self.registration_failures = failures
        self.registration_failures_count = failure_count
        return address

    def request_punch(self, target_peer_id, timeout=10.0):
        self.last_error = None

        if self.da is None or self.peer_id is None:
            self.last_error = "Connect to the DA before requesting a punch"
            return None

        try:
            self.da.send({
                "action": "PUNCH_REQUEST",
                "peer_id": self.peer_id,
                "target_peer_id": target_peer_id,
            })
        except (websocket.WebSocketException, OSError) as error:
            self.last_error = f"Could not send PUNCH_REQUEST: {error}"
            return None

        return self.wait_for_punch(timeout)

    def wait_for_punch(self, timeout=10.0):
        if self.da is None:
            self.last_error = "Connect to the DA before waiting for a punch"
            return None

        deadline = time.monotonic() + timeout

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.last_error = self.last_error or "Timed out waiting for PUNCH_START"
                return None

            try:
                message = self.da.receive(
                    timeout=remaining,
                    actions={"PUNCH_START", "ERROR"},
                )
            except (websocket.WebSocketException, OSError, DAProtocolError) as error:
                self.last_error = f"DA WebSocket receive failed: {error}"
                return None

            if message is None:
                self.last_error = self.last_error or "Timed out waiting for PUNCH_START"
                return None

            if message.get("action") == "ERROR":
                self.last_error = message.get("message", "The DA returned an error")
                return None

            if message.get("action") != "PUNCH_START":
                self.last_error = (
                    "Unexpected DA response while waiting for PUNCH_START: "
                    f"{message.get('action')}"
                )
                return None

            ip = message.get("peer_ip")
            port = message.get("peer_port")
            if (
                not isinstance(ip, str)
                or isinstance(port, bool)
                or not isinstance(port, int)
                or not 1 <= port <= 65535
            ):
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
        try:
            self.stop_chunk_service()
        finally:
            try:
                self._close_da()
            finally:
                self.sock.close()

    def start_chunk_service(self, file_names_by_id, files_dir):
        if self.da is None:
            raise ConnectionError("Connect to the DA before serving chunks")

        if self._chunk_thread is not None and self._chunk_thread.is_alive():
            raise RuntimeError("Chunk service is already running")

        self.last_error = None
        self._chunk_stop = threading.Event()
        self._chunk_thread = threading.Thread(
            target=self._serve_chunk_requests,
            args=(dict(file_names_by_id), files_dir, self._chunk_stop),
            daemon=True,
        )
        self._chunk_thread.start()

    def _serve_chunk_requests(self, file_names_by_id, files_dir, stop):
        while not stop.is_set():
            try:
                request = self.da.receive(
                    timeout=0.25,
                    actions={"SEND_CHUNK"},
                )
            except (OSError, DAProtocolError) as error:
                if not stop.is_set():
                    self.last_error = f"DA chunk listener failed: {error}"
                    print(self.last_error, flush=True)
                return

            if request is None:
                continue

            print("Received SEND_CHUNK:", request, flush=True)

            try:
                bytes_sent = handle_send_chunk(
                    self.sock,
                    request,
                    file_names_by_id,
                    files_dir,
                )
            except (KeyError, ValueError, OSError) as error:
                self.last_error = f"Could not serve requested chunk: {error}"
                print(self.last_error, flush=True)
                continue

            print(f"Sent {bytes_sent} UDP bytes", flush=True)

    def stop_chunk_service(self, timeout=1.0):
        if self._chunk_stop is None or self._chunk_thread is None:
            return

        self._chunk_stop.set()
        self._chunk_thread.join(timeout=timeout)

        if self._chunk_thread.is_alive():
            raise TimeoutError("Chunk service did not stop in time")

        self._chunk_stop = None
        self._chunk_thread = None