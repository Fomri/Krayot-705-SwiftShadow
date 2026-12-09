import json
import queue
import threading
import time

import websocket
from PySide6.QtCore import QObject, Signal

from da_websocket import DAProtocolError
from peer_client import PeerClient

PUNCH_TIMEOUT = 15
MAX_CHAT_DATAGRAM = 1200


class NetworkSignals(QObject):
    event = Signal(object)


class MessengerNetwork(threading.Thread):
    def __init__(self, login_peer_id, target_peer_id):
        super().__init__(daemon=True)

        self.login_peer_id = login_peer_id
        self.target_peer_id = target_peer_id
        self.signals = NetworkSignals()

        self._commands = queue.Queue()
        self._stop_event = threading.Event()

        self._peer = None
        self._logger = None
        self._remote_address = None
        self._connect_requested = False
        self._connect_deadline = None

    def connect_to_peer(self):
        self._commands.put(("connect", None))

    def send_message(self, text):
        self._commands.put(("send_message", text))

    def stop(self):
        self._stop_event.set()
        self._commands.put(("stop", None))

    def _emit(self, event_type, **details):
        self.signals.event.emit({
            "type": event_type,
            **details,
        })

    def _log(self, message, *args):
        if self._logger is not None:
            self._logger.info(message, *args)

    def run(self):
        try:
            self._peer = PeerClient(peer_id=self.login_peer_id)

            self._emit("status", text="Connecting to Google STUN and DA...")
            public_address = self._peer.register(timeout=15)

            if public_address is None:
                raise ConnectionError(
                    self._peer.last_error or "Could not connect to the DA"
                )

            self._logger = self._create_logger(self._peer.peer_id)
            title = f"Chat with Peer {self.target_peer_id}"
            self._log(
                "CONNECTED peer_id=%s public_address=%s",
                self._peer.peer_id,
                public_address,
            )

            self._emit(
                "connected",
                peer_id=self._peer.peer_id,
                public_address=public_address,
                title=title,
            )
            self._emit(
                "status",
                text=f"Connected to DA as Peer {self._peer.peer_id}",
            )

            while not self._stop_event.is_set():
                self._process_commands()

                if self._stop_event.is_set():
                    break

                self._check_connect_timeout()
                self._receive_da_message()
                self._receive_udp_message()

        except (
            ConnectionError,
            OSError,
            DAProtocolError,
            websocket.WebSocketException,
        ) as error:
            self._log("NETWORK_ERROR %s", error)
            self._emit("error", text=str(error))
        finally:
            if self._peer is not None:
                try:
                    self._log("DISCONNECTING peer_id=%s", self._peer.peer_id)
                    self._peer.close()
                except OSError as error:
                    self._emit(
                        "error",
                        text=f"Error while closing the Peer: {error}",
                    )

            self._emit("disconnected")
            self._emit("status", text="Disconnected")

    @staticmethod
    def _create_logger(peer_id):
        from .peer_logger import create_peer_logger

        return create_peer_logger(peer_id)

    def _process_commands(self):
        while True:
            try:
                command, value = self._commands.get_nowait()
            except queue.Empty:
                return

            if command == "stop":
                return

            if command == "connect":
                self._start_connection()
            elif command == "send_message":
                self._send_chat_message(value)

    def _start_connection(self):
        if self._peer is None or self._peer.da is None:
            self._emit("error", text="The DA connection is not ready")
            return

        if self._remote_address is not None:
            self._emit("status", text="Chat is already connected")
            return

        if self._connect_requested:
            return

        self._connect_requested = True
        self._connect_deadline = time.monotonic() + PUNCH_TIMEOUT + 3

        request = {
            "action": "PUNCH_REQUEST",
            "peer_id": self._peer.peer_id,
            "target_peer_id": self.target_peer_id,
        }

        self._peer.da.send(request)
        self._log(
            "PUNCH_REQUEST sent target_peer_id=%s",
            self.target_peer_id,
        )
        self._emit(
            "status",
            text=f"Requesting connection to Peer {self.target_peer_id}...",
        )

    def _check_connect_timeout(self):
        if (
            self._connect_requested
            and self._remote_address is None
            and self._connect_deadline is not None
            and time.monotonic() >= self._connect_deadline
        ):
            self._connect_requested = False
            self._connect_deadline = None
            self._log(
                "CONNECTION_TIMEOUT target_peer_id=%s",
                self.target_peer_id,
            )
            self._emit(
                "connection_failed",
                text="Connection timed out. Check that the other Peer is online.",
            )

    def _receive_da_message(self):
        if self._peer is None or self._peer.da is None:
            return

        try:
            message = self._peer.da.receive(
                timeout=0.05,
                actions={"PUNCH_START", "ERROR"},
            )
        except (
            ConnectionError,
            OSError,
            DAProtocolError,
            websocket.WebSocketException,
        ) as error:
            self._emit("error", text=f"DA connection failed: {error}")
            self._stop_event.set()
            return

        if message is None:
            return

        if message.get("action") == "ERROR":
            error_message = message.get("message", "The DA returned an error")
            self._log("DA_ERROR %s", error_message)
            self._connect_requested = False
            self._connect_deadline = None
            self._emit("connection_failed", text=error_message)
            return

        if message.get("action") == "PUNCH_START":
            self._handle_punch_start(message)

    def _handle_punch_start(self, message):
        remote_peer_id = message.get("peer_id")
        ip = message.get("peer_ip")
        port = message.get("peer_port")

        if remote_peer_id != self.target_peer_id:
            self._log(
                "IGNORED_PUNCH_START unexpected_peer_id=%s",
                remote_peer_id,
            )
            return

        if (
            not isinstance(ip, str)
            or isinstance(port, bool)
            or not isinstance(port, int)
            or not 1 <= port <= 65535
        ):
            self._emit("error", text="The DA sent an invalid peer address")
            return

        address = (ip, port)

        if self._remote_address == address:
            return

        self._emit(
            "status",
            text=f"Punching to Peer {remote_peer_id}...",
        )
        self._log(
            "PUNCH_START peer_id=%s address=%s",
            remote_peer_id,
            address,
        )

        punched_address = self._peer._punch(
            address,
            time.monotonic() + PUNCH_TIMEOUT,
        )

        if punched_address is None:
            self._connect_requested = False
            self._connect_deadline = None
            error_message = self._peer.last_error or "UDP hole punching failed"
            self._log(
                "PUNCH_FAILED peer_id=%s address=%s error=%s",
                remote_peer_id,
                address,
                error_message,
            )
            self._emit("connection_failed", text=error_message)
            return

        self._remote_address = punched_address
        self._connect_requested = False
        self._connect_deadline = None

        title = f"Chat with Peer {self.target_peer_id}"
        self._log(
            "PUNCH_SUCCEEDED peer_id=%s address=%s",
            remote_peer_id,
            punched_address,
        )
        self._emit(
            "chat_connected",
            peer_id=remote_peer_id,
            address=punched_address,
            title=title,
        )
        self._emit("status", text=f"Chat connected to Peer {remote_peer_id}")

    def _receive_udp_message(self):
        if self._peer is None:
            return

        try:
            data, sender = self._peer.receive_data(timeout=0.05)
        except OSError as error:
            self._log("UDP_RECEIVE_ERROR %s", error)
            self._emit("error", text=f"UDP receive failed: {error}")
            return

        if data is None:
            return

        try:
            message = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return

        if not isinstance(message, dict):
            return

        action = message.get("action")

        if action in {"PUNCH", "PUNCH_ACK", "KEEPALIVE"}:
            return

        if action != "CHAT_MESSAGE":
            return

        if self._remote_address is None or sender != self._remote_address:
            self._log(
                "IGNORED_UDP_MESSAGE unexpected_address=%s",
                sender,
            )
            return

        if message.get("peer_id") != self.target_peer_id:
            self._log(
                "IGNORED_UDP_MESSAGE unexpected_peer_id=%s address=%s",
                message.get("peer_id"),
                sender,
            )
            return

        text = message.get("text")
        if not isinstance(text, str):
            return

        title = f"Chat with Peer {self.target_peer_id}"
        self._log(
            "MESSAGE_RECEIVED peer_id=%s address=%s chat_title=%s",
            self.target_peer_id,
            sender,
            title,
        )
        self._emit(
            "message",
            text=text,
            mine=False,
            peer_id=self.target_peer_id,
        )

    def _send_chat_message(self, text):
        if self._peer is None or self._remote_address is None:
            self._emit("error", text="Connect to the other Peer first")
            return

        payload = json.dumps({
            "action": "CHAT_MESSAGE",
            "peer_id": self._peer.peer_id,
            "text": text,
        }).encode("utf-8")

        if len(payload) > MAX_CHAT_DATAGRAM:
            self._emit(
                "error",
                text=f"Message is too long. Maximum packet size is {MAX_CHAT_DATAGRAM} bytes.",
            )
            return

        try:
            self._peer.sock.sendto(payload, self._remote_address)
        except OSError as error:
            self._log("UDP_SEND_ERROR %s", error)
            self._emit("error", text=f"Could not send message: {error}")
            return

        title = f"Chat with Peer {self.target_peer_id}"
        self._log(
            "MESSAGE_SENT peer_id=%s address=%s chat_title=%s",
            self.target_peer_id,
            self._remote_address,
            title,
        )
        self._emit("message", text=text, mine=True, peer_id=self._peer.peer_id)