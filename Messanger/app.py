import sys
from datetime import datetime

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QApplication,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPushButton,
    QPlainTextEdit,
    QVBoxLayout,
    QWidget,
    QInputDialog,
)

from .network import MessengerNetwork


STYLE = """
QMainWindow, QWidget {
    background-color: #10151f;
    color: #e8edf5;
    font-family: Arial;
    font-size: 14px;
}
QFrame#header {
    background-color: #1b2533;
    border: 1px solid #2d3b4e;
    border-radius: 12px;
}
QLabel#appTitle {
    color: #ffffff;
    font-size: 25px;
    font-weight: 700;
}
QLabel#peerLabel {
    color: #a9bad0;
    font-size: 13px;
}
QLabel#statusLabel {
    color: #88d6aa;
    font-weight: 600;
}
QPlainTextEdit {
    background-color: #151d29;
    border: 1px solid #2b394b;
    border-radius: 10px;
    padding: 12px;
    selection-background-color: #3478c8;
}
QLineEdit {
    background-color: #151d29;
    border: 1px solid #34445a;
    border-radius: 8px;
    padding: 10px;
    color: #ffffff;
}
QPushButton {
    background-color: #3478c8;
    color: white;
    border: none;
    border-radius: 8px;
    padding: 10px 16px;
    font-weight: 600;
}
QPushButton:hover {
    background-color: #438ce0;
}
QPushButton:disabled {
    background-color: #3a4655;
    color: #aab3bf;
}
"""


def ask_peer_ids():
    login_text, accepted = QInputDialog.getText(
        None,
        "SwiftShadow Messenger",
        "Enter your Peer ID to log in, or leave blank to sign up:",
    )
    if not accepted:
        return None

    login_text = login_text.strip()
    login_peer_id = None

    if login_text:
        try:
            login_peer_id = int(login_text)
        except ValueError:
            QMessageBox.critical(None, "Invalid Peer ID", "Peer ID must be a number.")
            return None

        if login_peer_id <= 0:
            QMessageBox.critical(
                None,
                "Invalid Peer ID",
                "Peer ID must be a positive number.",
            )
            return None

    target_text, accepted = QInputDialog.getText(
        None,
        "Connect to a Peer",
        "Enter the other Peer ID:",
    )
    if not accepted:
        return None

    try:
        target_peer_id = int(target_text.strip())
    except ValueError:
        QMessageBox.critical(
            None,
            "Invalid Peer ID",
            "The other Peer ID must be a number.",
        )
        return None

    if target_peer_id <= 0:
        QMessageBox.critical(
            None,
            "Invalid Peer ID",
            "The other Peer ID must be a positive number.",
        )
        return None

    return login_peer_id, target_peer_id


class MessengerWindow(QMainWindow):
    def __init__(self, login_peer_id, target_peer_id):
        super().__init__()

        self.target_peer_id = target_peer_id
        self.peer_id = None
        self.connected_to_peer = False

        self.setWindowTitle("SwiftShadow Messenger")
        self.resize(820, 620)

        central = QWidget()
        self.setCentralWidget(central)

        layout = QVBoxLayout(central)
        layout.setContentsMargins(22, 22, 22, 22)
        layout.setSpacing(16)

        header = QWidget()
        header.setObjectName("header")
        header_layout = QVBoxLayout(header)
        header_layout.setContentsMargins(20, 16, 20, 16)

        self.title_label = QLabel("SwiftShadow Messenger")
        self.title_label.setObjectName("appTitle")

        self.peer_label = QLabel("Connecting...")
        self.peer_label.setObjectName("peerLabel")

        self.status_label = QLabel("Starting connection...")
        self.status_label.setObjectName("statusLabel")

        header_layout.addWidget(self.title_label)
        header_layout.addWidget(self.peer_label)
        header_layout.addWidget(self.status_label)
        layout.addWidget(header)

        self.conversation_title = QLabel(
            f"Chat with Peer {self.target_peer_id}"
        )
        self.conversation_title.setStyleSheet(
            "font-size: 18px; font-weight: 600; padding: 4px;"
        )
        layout.addWidget(self.conversation_title)

        self.transcript = QPlainTextEdit()
        self.transcript.setReadOnly(True)
        self.transcript.setPlaceholderText(
            "Messages will appear here after the Peers connect."
        )
        layout.addWidget(self.transcript, stretch=1)

        instructions = QLabel(
            "Keep both apps open. Only one Peer should press Connect; "
            "the other Peer waits for the incoming request."
        )
        instructions.setWordWrap(True)
        instructions.setStyleSheet("color: #9eacbd;")
        layout.addWidget(instructions)

        controls = QHBoxLayout()

        self.connect_button = QPushButton("Connect")
        self.connect_button.clicked.connect(self._connect_clicked)
        controls.addWidget(self.connect_button)

        self.message_input = QLineEdit()
        self.message_input.setPlaceholderText("Write a message...")
        self.message_input.returnPressed.connect(self._send_clicked)
        self.message_input.setEnabled(False)
        controls.addWidget(self.message_input, stretch=1)

        self.send_button = QPushButton("Send")
        self.send_button.clicked.connect(self._send_clicked)
        self.send_button.setEnabled(False)
        controls.addWidget(self.send_button)

        layout.addLayout(controls)

        self.network = MessengerNetwork(login_peer_id, target_peer_id)
        self.network.signals.event.connect(self._handle_network_event)
        self.network.start()

    def _connect_clicked(self):
        self.connect_button.setEnabled(False)
        self.status_label.setText("Requesting hole punch...")
        self.network.connect_to_peer()

    def _send_clicked(self):
        text = self.message_input.text().strip()
        if not text:
            return

        self.network.send_message(text)
        self.message_input.clear()

    def _append_message(self, text, mine):
        timestamp = datetime.now().strftime("%H:%M:%S")
        sender = "You" if mine else f"Peer {self.target_peer_id}"
        self.transcript.appendPlainText(f"[{timestamp}] {sender}: {text}")

    def _handle_network_event(self, event):
        event_type = event.get("type")

        if event_type == "connected":
            self.peer_id = event["peer_id"]
            self.peer_label.setText(
                f"Your Peer ID: {self.peer_id}  |  "
                f"Other Peer ID: {self.target_peer_id}"
            )
            self.status_label.setText("Connected to DA; waiting for Peer...")
            self.connect_button.setEnabled(True)

        elif event_type == "status":
            self.status_label.setText(event.get("text", ""))

        elif event_type == "chat_connected":
            self.connected_to_peer = True
            self.status_label.setText(
                f"Direct UDP connection with Peer {event['peer_id']}"
            )
            self.connect_button.setEnabled(False)
            self.message_input.setEnabled(True)
            self.send_button.setEnabled(True)
            self.message_input.setFocus()

        elif event_type == "message":
            self._append_message(
                event.get("text", ""),
                event.get("mine", False),
            )

        elif event_type == "connection_failed":
            self.status_label.setText(event.get("text", "Connection failed"))
            self.connect_button.setEnabled(True)
            QMessageBox.warning(
                self,
                "Connection failed",
                event.get("text", "Could not connect to the other Peer."),
            )

        elif event_type == "error":
            self.status_label.setText(event.get("text", "Network error"))
            QMessageBox.warning(
                self,
                "Network message",
                event.get("text", "An unexpected network error occurred."),
            )

        elif event_type == "disconnected":
            self.connected_to_peer = False
            self.message_input.setEnabled(False)
            self.send_button.setEnabled(False)

    def closeEvent(self, event):
        self.network.stop()
        self.network.join(timeout=20)

        if self.network.is_alive():
            QMessageBox.warning(
                self,
                "Please wait",
                "The network connection is still closing. Try closing the window again.",
            )
            event.ignore()
            return

        event.accept()


def main():
    app = QApplication(sys.argv)
    app.setStyle("Fusion")
    app.setStyleSheet(STYLE)

    peer_ids = ask_peer_ids()
    if peer_ids is None:
        return 0

    login_peer_id, target_peer_id = peer_ids
    window = MessengerWindow(login_peer_id, target_peer_id)
    window.show()

    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())