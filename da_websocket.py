import json
import threading
import time
from collections import deque

import websocket


class DAProtocolError(Exception):
    pass


class DAWebSocketClient:
    def __init__(self, url, connect_timeout=5):
        self._socket = websocket.create_connection(
            url,
            timeout=connect_timeout,
        )
        self._socket.settimeout(None)

        self._messages = deque()
        self._message_condition = threading.Condition()
        self._send_lock = threading.Lock()
        self._request_lock = threading.Lock()
        self._closed = threading.Event()

        self._receiver = threading.Thread(
            target=self._receive_messages,
            daemon=True,
        )
        self._receiver.start()

    def send(self, message):
        if self._closed.is_set():
            raise ConnectionError("DA WebSocket is closed")

        payload = json.dumps(message)

        with self._send_lock:
            if self._closed.is_set():
                raise ConnectionError("DA WebSocket is closed")
            self._socket.send(payload)

    def receive(self, timeout=None, actions=None, predicate=None):
        accepted_actions = None if actions is None else set(actions)
        deadline = None if timeout is None else time.monotonic() + timeout

        with self._message_condition:
            while True:
                for index, message in enumerate(self._messages):
                    if isinstance(message, Exception):
                        del self._messages[index]
                        raise message

                    action = message.get("action")
                    matches = (
                        accepted_actions is None
                        or action in accepted_actions
                    )

                    if matches and predicate is not None and action != "ERROR":
                        matches = predicate(message)

                    if matches:
                        del self._messages[index]
                        return message

                if self._closed.is_set():
                    raise ConnectionError("DA WebSocket is closed")

                if deadline is None:
                    self._message_condition.wait()
                    continue

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None

                self._message_condition.wait(remaining)

    def _queue_message(self, message):
        with self._message_condition:
            self._messages.append(message)
            self._message_condition.notify_all()

    def _receive_messages(self):
        while not self._closed.is_set():
            try:
                raw_message = self._socket.recv()
            except (websocket.WebSocketException, OSError) as error:
                if not self._closed.is_set():
                    self._queue_message(
                        ConnectionError(f"DA WebSocket receive failed: {error}")
                    )
                return

            if raw_message == "":
                if not self._closed.is_set():
                    self._queue_message(
                        ConnectionError("DA closed the WebSocket")
                    )
                return

            try:
                message = json.loads(raw_message)
            except (TypeError, ValueError):
                self._queue_message(DAProtocolError("DA sent invalid JSON"))
                continue

            if not isinstance(message, dict):
                self._queue_message(
                    DAProtocolError("DA message must be a JSON object")
                )
                continue

            self._queue_message(message)

    def close(self):
        if self._closed.is_set():
            return

        self._closed.set()

        with self._message_condition:
            self._message_condition.notify_all()

        self._socket.abort()
        self._receiver.join(timeout=1)
        self._socket.shutdown()

    def request(self, message, timeout=None, actions=None, predicate=None):
        with self._request_lock:
            self.send(message)
            return self.receive(
                timeout=timeout,
                actions=actions,
                predicate=predicate,
            )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()