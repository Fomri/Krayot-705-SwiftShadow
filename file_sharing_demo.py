import hashlib
import logging
import sys
import threading
from logging.handlers import RotatingFileHandler
from pathlib import Path

import websocket
from PySide6.QtCore import QObject, QTimer, Qt, Signal
from PySide6.QtWidgets import (
    QApplication,
    QDialog,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QMainWindow,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QScrollArea,
    QStackedWidget,
    QVBoxLayout,
    QWidget,
)

from chunk_client import request_file_info, validate_file_hash
from chunk_requester import run_requests
from da_websocket import DAProtocolError
from download import create_download_session
from peer_client import PeerClient


ROOT = Path(__file__).resolve().parent
FILES_DIR = ROOT / "files"
LOGS_DIR = ROOT / "logs"

DA_TIMEOUT = 5.0
PUNCH_TIMEOUT = 20.0
PIECE_TIMEOUT = 20.0


class NetworkSignals(QObject):
    event = Signal(object)


class PeerLogStream:
    def __init__(self, console, logger):
        self.console = console
        self.logger = logger
        self.lock = threading.Lock()
        self.pending = ""

    def write(self, text):
        written = self.console.write(text)

        with self.lock:
            self.pending += text
            while "\n" in self.pending:
                line, self.pending = self.pending.split("\n", 1)
                if line:
                    self.logger.info("PEER_IO %s", line)

        return written

    def flush(self):
        self.console.flush()

        with self.lock:
            if self.pending:
                self.logger.info("PEER_IO %s", self.pending)
                self.pending = ""


class FileSharingNetwork:
    def __init__(self, files_dir):
        self.files_dir = files_dir
        self.signals = NetworkSignals()

        self.peer = None
        self.logger = None
        self._previous_stdout = None
        self._log_stream = None

        self.catalog = []
        self.owned_file_ids = set()

        self._busy = threading.Event()
        self._stop = threading.Event()
        self._pause_punch_listener = threading.Event()
        self._punch_lock = threading.Lock()
        self._punch_thread = None

        self._session_lock = threading.Lock()
        self._download_session = None
        self._logged_pieces = set()

    def _emit(self, event_type, **details):
        self.signals.event.emit({
            "type": event_type,
            **details,
        })

    def _log(self, message, *args):
        if self.logger is not None:
            self.logger.info(message, *args)

    @staticmethod
    def _create_logger(peer_id):
        LOGS_DIR.mkdir(parents=True, exist_ok=True)

        logger = logging.getLogger(f"swiftshadow.file-demo.peer.{peer_id}")
        logger.setLevel(logging.INFO)
        logger.propagate = False

        if not logger.handlers:
            handler = RotatingFileHandler(
                LOGS_DIR / f"peer_{peer_id}.log",
                maxBytes=2_000_000,
                backupCount=3,
                encoding="utf-8",
            )
            handler.setFormatter(logging.Formatter(
                "%(asctime)s %(levelname)s %(message)s"
            ))
            logger.addHandler(handler)

        return logger

    def _scan_local_files(self):
        self.files_dir.mkdir(parents=True, exist_ok=True)
        files = []

        for path in sorted(self.files_dir.iterdir(), key=lambda item: item.name.casefold()):
            if path.is_symlink() or not path.is_file():
                continue

            digest = hashlib.sha256()
            with path.open("rb") as source:
                while True:
                    block = source.read(1024 * 1024)
                    if not block:
                        break
                    digest.update(block)

            files.append({
                "file_name": path.name,
                "file_size": path.stat().st_size,
                "file_hash": digest.hexdigest(),
            })

        return files

    def connect(self, peer_id):
        if self._busy.is_set():
            return False

        self._busy.set()
        threading.Thread(
            target=self._connect_worker,
            args=(peer_id,),
            daemon=True,
        ).start()
        return True

    def _connect_worker(self, peer_id):
        peer = None

        try:
            local_files = self._scan_local_files()
            self._emit("connection_status", text="Connecting to the DA...")

            peer = PeerClient(peer_id=peer_id, files=local_files)
            address = peer.register(timeout=15.0)

            if address is None:
                raise ConnectionError(
                    peer.last_error or "Could not connect to the DA"
                )

            self.peer = peer
            self.logger = self._create_logger(peer.peer_id)

            self._previous_stdout = sys.stdout
            self._log_stream = PeerLogStream(sys.stdout, self.logger)
            sys.stdout = self._log_stream

            self._log(
                "CONNECTED peer_id=%s public_address=%s",
                peer.peer_id,
                address,
            )

            failures = list(peer.registration_failures)
            failed_names = set(failures)
            local_names = {
                entry["file_name"]
                for entry in local_files
                if entry["file_name"] not in failed_names
            }

            file_names_by_id = {}
            owned_ids = set()

            for entry in peer.file_catalog:
                file_id = entry.get("file_id")
                file_name = entry.get("file_name")

                if (
                    isinstance(file_id, bool)
                    or not isinstance(file_id, int)
                    or file_id <= 0
                    or not isinstance(file_name, str)
                ):
                    continue

                if file_name in local_names:
                    file_names_by_id[file_id] = file_name
                    owned_ids.add(file_id)

            if file_names_by_id:
                peer.start_chunk_service(file_names_by_id, self.files_dir)
                self._log(
                    "CHUNK_SERVICE_STARTED file_ids=%s",
                    sorted(file_names_by_id),
                )

            self.catalog = list(peer.file_catalog)
            self.owned_file_ids = owned_ids
            self._stop.clear()
            self._punch_thread = threading.Thread(
                target=self._listen_for_punches,
                daemon=True,
            )
            self._punch_thread.start()

            self._emit(
                "connected",
                peer_id=peer.peer_id,
                catalog=self.catalog,
                owned_file_ids=owned_ids,
                failures=failures,
                failures_count=peer.registration_failures_count,
            )

        except (
            ConnectionError,
            DAProtocolError,
            OSError,
            RuntimeError,
            ValueError,
            websocket.WebSocketException,
        ) as error:
            if peer is not None:
                try:
                    peer.close()
                except OSError:
                    pass

            self.peer = None
            self._emit("connection_failed", text=str(error))

        finally:
            self._busy.clear()

    def _listen_for_punches(self):
        while not self._stop.is_set():
            if self._pause_punch_listener.is_set():
                self._stop.wait(0.05)
                continue

            peer = self.peer
            if peer is None or peer.da is None:
                return

            try:
                with self._punch_lock:
                    if self._pause_punch_listener.is_set():
                        continue

                    address = peer.wait_for_punch(timeout=0.4)

                if address is not None:
                    self._log("PUNCH_ACCEPTED address=%s", address)

            except (
                ConnectionError,
                DAProtocolError,
                OSError,
                websocket.WebSocketException,
            ) as error:
                if not self._stop.is_set():
                    self._log("PUNCH_LISTENER_ERROR %s", error)
                    self._emit("background_error", text=str(error))
                return

    def start_download(self, file_id, file_name):
        if self._busy.is_set():
            return False

        self._busy.set()
        threading.Thread(
            target=self._download_worker,
            args=(file_id, file_name),
            daemon=True,
        ).start()
        return True

    def _download_worker(self, file_id, selected_name):
        output_path = None
        output_may_exist = False
        session = None

        try:
            peer = self.peer
            if peer is None or peer.da is None or peer.peer_id is None:
                raise ConnectionError("The peer is not connected to the DA")

            self._emit("download_status", text="Checking available holders...")
            self._log("FILE_INFO_REQUEST file_id=%s", file_id)

            info = request_file_info(
                peer.da,
                file_id,
                timeout=DA_TIMEOUT,
            )

            if info is None:
                raise TimeoutError("The DA did not answer the FILE_INFO request")

            if info.get("action") == "ERROR":
                raise RuntimeError(
                    info.get("message", "The DA rejected the FILE_INFO request")
                )

            if info.get("status") != "SUCCESS":
                raise RuntimeError(
                    info.get("message", "Could not retrieve file information")
                )

            file_name = info.get("file_name")
            if not isinstance(file_name, str) or not file_name:
                raise ValueError("The DA returned an invalid file name")

            if Path(file_name).name != file_name or file_name in {".", ".."}:
                raise ValueError("The file name returned by the DA is unsafe")

            if file_name != selected_name:
                raise RuntimeError(
                    "The file name changed in the DA catalog. Refresh the list."
                )

            peers = info.get("peers")
            if not isinstance(peers, list):
                raise ValueError("The DA returned an invalid holders list")

            holders = []
            for entry in peers:
                if not isinstance(entry, dict):
                    continue

                source_id = entry.get("peer_id")
                if (
                    isinstance(source_id, bool)
                    or not isinstance(source_id, int)
                    or source_id <= 0
                    or source_id == peer.peer_id
                ):
                    continue

                if source_id not in holders:
                    holders.append(source_id)

            file_size = info.get("file_size")
            if (
                isinstance(file_size, bool)
                or not isinstance(file_size, int)
                or file_size < 0
            ):
                raise ValueError("The DA returned an invalid file size")

            if file_size > 0 and not holders:
                raise RuntimeError(
                    "There are no available peers holding this file right now."
                )

            self._log(
                "AVAILABLE_HOLDERS file_id=%s peer_ids=%s",
                file_id,
                holders,
            )

            self._emit(
                "download_status",
                text="Establishing direct connections to file holders...",
            )

            source_addresses = {}
            self._pause_punch_listener.set()

            with self._punch_lock:
                for source_id in holders:
                    self._log(
                        "PUNCH_REQUEST target_peer_id=%s",
                        source_id,
                    )

                    address = peer.request_punch(
                        source_id,
                        timeout=PUNCH_TIMEOUT,
                    )

                    if address is None:
                        raise ConnectionError(
                            f"Could not connect to Peer {source_id}: "
                            f"{peer.last_error or 'hole punching failed'}"
                        )

                    source_addresses[source_id] = address
                    self._log(
                        "PUNCH_SUCCEEDED peer_id=%s address=%s",
                        source_id,
                        address,
                    )

            output_path = self.files_dir / file_name
            if output_path.exists():
                raise FileExistsError(
                    f"{output_path} already exists. Move or rename it before "
                    "downloading this file."
                )

            self._emit(
                "download_status",
                text="Preparing chunk transfer...",
            )
            self._log(
                "DOWNLOAD_STARTED file_id=%s file_name=%s sources=%s",
                file_id,
                file_name,
                sorted(source_addresses),
            )

            output_may_exist = True
            session = create_download_session(
                peer=peer,
                file_id=file_id,
                output_path=output_path,
                source_addresses=source_addresses,
            )

            with self._session_lock:
                self._download_session = session
                self._logged_pieces.clear()

            finished, requested = run_requests(
                da_client=peer.da,
                file_id=file_id,
                piece_sources=session.plan["piece_sources"],
                next_request_queue=session.next_request_queue,
                receiver=session.receiver,
                piece_timeout=PIECE_TIMEOUT,
                da_request_timeout=DA_TIMEOUT,
                max_attempts_per_peer=1,
            )

            self._log("CHUNK_REQUESTS_ACCEPTED pieces=%s", requested)

            if not finished:
                raise RuntimeError(
                    "The download stopped before all pieces arrived. "
                    "One or more available peers may have gone offline."
                )

            session.output_file.flush()
            session.close()
            session = None

            if not validate_file_hash(
                output_path,
                info.get("file_hash"),
            ):
                raise ValueError(
                    "The downloaded file failed SHA-256 verification."
                )

            self._log(
                "DOWNLOAD_COMPLETED file_id=%s file_name=%s path=%s",
                file_id,
                file_name,
                output_path,
            )
            output_may_exist = False
            self._emit(
                "download_succeeded",
                file_name=file_name,
                path=str(output_path),
            )

        except (
            ConnectionError,
            DAProtocolError,
            FileExistsError,
            OSError,
            RuntimeError,
            TimeoutError,
            ValueError,
            websocket.WebSocketException,
        ) as error:
            self._log(
                "DOWNLOAD_FAILED file_id=%s error=%s: %s",
                file_id,
                type(error).__name__,
                error,
            )

            if session is not None:
                try:
                    session.close()
                except OSError as close_error:
                    self._log("DOWNLOAD_CLEANUP_ERROR %s", close_error)

            if output_may_exist and output_path is not None:
                try:
                    output_path.unlink(missing_ok=True)
                except OSError as cleanup_error:
                    self._log("PARTIAL_FILE_CLEANUP_ERROR %s", cleanup_error)

            self._emit(
                "download_failed",
                text=f"{type(error).__name__}: {error}",
            )

        finally:
            with self._session_lock:
                self._download_session = None

            self._pause_punch_listener.clear()
            self._busy.clear()

    def progress_snapshot(self):
        with self._session_lock:
            session = self._download_session

        if session is None:
            return None

        with session.receiver._lock:
            completed = len(session.receiver.chunks)
            sources = dict(session.receiver.source_of)

        for piece_id, source_id in sources.items():
            if piece_id not in self._logged_pieces:
                self._logged_pieces.add(piece_id)
                self._log(
                    "PIECE_RECEIVED piece_id=%s source_peer_id=%s",
                    piece_id,
                    source_id,
                )

        return completed, len(session.plan["piece_sources"])

    def shutdown(self):
        self._stop.set()
        self._pause_punch_listener.set()

        if self._punch_thread is not None:
            self._punch_thread.join(timeout=1.0)

        if self.peer is not None:
            try:
                self._log("DISCONNECTING peer_id=%s", self.peer.peer_id)
                self.peer.close()
            except OSError as error:
                self._log("DISCONNECT_ERROR %s", error)

        if self._log_stream is not None:
            self._log_stream.flush()

        if self._previous_stdout is not None and sys.stdout is self._log_stream:
            sys.stdout = self._previous_stdout

        if self.logger is not None:
            for handler in self.logger.handlers[:]:
                handler.flush()
                handler.close()
                self.logger.removeHandler(handler)


STYLE = """
QMainWindow, QWidget {
    background-color: #111827;
    color: #e5e7eb;
}
QLabel#title {
    color: #ffffff;
    font-size: 30px;
    font-weight: 700;
}
QLabel#subtitle {
    color: #9ca3af;
    font-size: 14px;
}
QWidget#card {
    background-color: #1f2937;
    border: 1px solid #374151;
    border-radius: 14px;
}
QLineEdit {
    background-color: #111827;
    border: 1px solid #4b5563;
    border-radius: 9px;
    padding: 11px;
    color: #ffffff;
}
QPushButton {
    background-color: #2563eb;
    border: none;
    border-radius: 9px;
    padding: 11px 16px;
    color: white;
    font-weight: 600;
}
QPushButton:hover {
    background-color: #3b82f6;
}
QPushButton:disabled {
    background-color: #374151;
    color: #9ca3af;
}
QProgressBar {
    background-color: #1f2937;
    border: 1px solid #374151;
    border-radius: 8px;
    min-height: 18px;
    text-align: center;
}
QProgressBar::chunk {
    background-color: #3b82f6;
    border-radius: 7px;
}
"""


class FileSharingWindow(QMainWindow):
    def __init__(self, network):
        super().__init__()

        self.network = network
        self.catalog = []
        self.owned_file_ids = set()

        self.setWindowTitle("SwiftShadow")
        self.resize(900, 680)

        self.stack = QStackedWidget()
        self.setCentralWidget(self.stack)

        self.login_page = self._build_login_page()
        self.home_page = self._build_home_page()
        self.files_page = self._build_files_page()
        self.download_page = self._build_download_page()

        self.stack.addWidget(self.login_page)
        self.stack.addWidget(self.home_page)
        self.stack.addWidget(self.files_page)
        self.stack.addWidget(self.download_page)
        self.stack.setCurrentWidget(self.login_page)

        self.network.signals.event.connect(self._handle_network_event)

        self.progress_timer = QTimer(self)
        self.progress_timer.timeout.connect(self._update_progress)

    def _build_login_page(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setAlignment(Qt.AlignmentFlag.AlignCenter)

        card = QWidget()
        card.setObjectName("card")
        card.setMaximumWidth(440)

        card_layout = QVBoxLayout(card)
        card_layout.setContentsMargins(30, 30, 30, 30)
        card_layout.setSpacing(16)

        title = QLabel("SwiftShadow")
        title.setObjectName("title")
        subtitle = QLabel("Connect to the network and share files directly.")
        subtitle.setObjectName("subtitle")
        subtitle.setWordWrap(True)

        self.peer_id_input = QLineEdit()
        self.peer_id_input.setPlaceholderText("Peer ID")

        self.login_button = QPushButton("Log in")
        self.login_button.clicked.connect(self._login)

        self.register_button = QPushButton("Register as a new peer")
        self.register_button.clicked.connect(
            lambda: self._start_connection(None)
        )

        self.login_status = QLabel("")
        self.login_status.setObjectName("subtitle")
        self.login_status.setWordWrap(True)

        card_layout.addWidget(title)
        card_layout.addWidget(subtitle)
        card_layout.addWidget(self.peer_id_input)
        card_layout.addWidget(self.login_button)
        card_layout.addWidget(self.register_button)
        card_layout.addWidget(self.login_status)

        layout.addWidget(card, alignment=Qt.AlignmentFlag.AlignCenter)
        return page

    def _build_home_page(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setAlignment(Qt.AlignmentFlag.AlignCenter)

        title = QLabel("SwiftShadow")
        title.setObjectName("title")

        self.peer_status = QLabel("")
        self.peer_status.setObjectName("subtitle")

        open_files = QPushButton("Open file list")
        open_files.clicked.connect(self._open_files)

        exit_button = QPushButton("Exit")
        exit_button.clicked.connect(self.close)

        layout.addWidget(title, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(self.peer_status, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addSpacing(20)
        layout.addWidget(open_files)
        layout.addWidget(exit_button)
        return page

    def _build_files_page(self):
        page = QWidget()
        layout = QVBoxLayout(page)

        header = QHBoxLayout()
        back_button = QPushButton("Back")
        back_button.clicked.connect(
            lambda: self.stack.setCurrentWidget(self.home_page)
        )

        title = QLabel("Files on the network")
        title.setObjectName("title")

        header.addWidget(back_button)
        header.addWidget(title, stretch=1)
        layout.addLayout(header)

        self.files_scroll = QScrollArea()
        self.files_scroll.setWidgetResizable(True)

        self.files_container = QWidget()
        self.files_rows = QVBoxLayout(self.files_container)
        self.files_rows.setSpacing(10)

        self.files_scroll.setWidget(self.files_container)
        layout.addWidget(self.files_scroll)
        return page

    def _build_download_page(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setAlignment(Qt.AlignmentFlag.AlignCenter)

        title = QLabel("Downloading")
        title.setObjectName("title")

        self.download_name = QLabel("")
        self.download_name.setObjectName("subtitle")

        self.download_status = QLabel("Preparing transfer...")
        self.download_status.setWordWrap(True)
        self.download_status.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 0)
        self.progress_bar.setMaximumWidth(560)

        layout.addWidget(title, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(self.download_name, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(self.progress_bar, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(self.download_status, alignment=Qt.AlignmentFlag.AlignCenter)
        return page

    def _login(self):
        value = self.peer_id_input.text().strip()

        try:
            peer_id = int(value)
        except ValueError:
            QMessageBox.warning(
                self,
                "Invalid Peer ID",
                "Enter a positive numeric Peer ID.",
            )
            return

        if peer_id <= 0:
            QMessageBox.warning(
                self,
                "Invalid Peer ID",
                "Peer ID must be positive.",
            )
            return

        self._start_connection(peer_id)

    def _start_connection(self, peer_id):
        self.login_button.setEnabled(False)
        self.register_button.setEnabled(False)
        self.login_status.setText("Connecting to the DA and scanning files...")

        if not self.network.connect(peer_id):
            self.login_button.setEnabled(True)
            self.register_button.setEnabled(True)
            self.login_status.setText("A network operation is already running.")

    def _open_files(self):
        self._populate_files()
        self.stack.setCurrentWidget(self.files_page)

    def _clear_file_rows(self):
        while self.files_rows.count():
            item = self.files_rows.takeAt(0)
            widget = item.widget()
            if widget is not None:
                widget.deleteLater()

    def _populate_files(self):
        self._clear_file_rows()

        if not self.catalog:
            empty = QLabel("The DA returned an empty file catalog.")
            empty.setObjectName("subtitle")
            self.files_rows.addWidget(empty)
            self.files_rows.addStretch()
            return

        for entry in self.catalog:
            file_id = entry.get("file_id")
            file_name = entry.get("file_name")

            if (
                isinstance(file_id, bool)
                or not isinstance(file_id, int)
                or not isinstance(file_name, str)
            ):
                continue

            row = QWidget()
            row.setObjectName("card")
            row_layout = QHBoxLayout(row)

            id_label = QLabel(str(file_id))
            id_label.setMinimumWidth(90)

            name_label = QLabel(file_name)
            name_label.setWordWrap(True)

            button = QPushButton()
            if file_id in self.owned_file_ids:
                button.setText("Already own")
                button.setEnabled(False)
                button.setStyleSheet(
                    "QPushButton:disabled { background-color: #374151; "
                    "color: #9ca3af; }"
                )
            else:
                button.setText("Download")
                button.clicked.connect(
                    lambda checked=False, fid=file_id, name=file_name:
                    self._start_download(fid, name)
                )

            row_layout.addWidget(id_label)
            row_layout.addWidget(name_label, stretch=1)
            row_layout.addWidget(button)
            self.files_rows.addWidget(row)

        self.files_rows.addStretch()

    def _start_download(self, file_id, file_name):
        self.download_name.setText(file_name)
        self.download_status.setText("Checking available peers...")
        self.progress_bar.setRange(0, 0)
        self.stack.setCurrentWidget(self.download_page)

        if not self.network.start_download(file_id, file_name):
            QMessageBox.warning(
                self,
                "Transfer in progress",
                "Another network operation is already running.",
            )
            self.stack.setCurrentWidget(self.files_page)
            return

        self.progress_timer.start(200)

    def _update_progress(self):
        snapshot = self.network.progress_snapshot()
        if snapshot is None:
            return

        completed, total = snapshot
        maximum = max(total, 1)
        self.progress_bar.setRange(0, maximum)
        self.progress_bar.setValue(completed if total else 1)

        if total:
            self.download_status.setText(
                f"Received {completed} of {total} pieces"
            )
        else:
            self.download_status.setText("Finalizing empty file...")

    def _show_failures(self, failures):
        dialog = QDialog(self)
        dialog.setWindowTitle("Files that failed to upload")
        dialog.resize(480, 360)

        layout = QVBoxLayout(dialog)
        items = QListWidget()
        items.addItems(failures)
        layout.addWidget(items)

        close_button = QPushButton("Close")
        close_button.clicked.connect(dialog.accept)
        layout.addWidget(close_button)
        dialog.exec()

    def _show_partial_registration(self, failures, failure_count):
        message = QMessageBox(self)
        message.setIcon(QMessageBox.Icon.Information)
        message.setWindowTitle("Registration completed partially")
        message.setText(
            f"Registration succeeded, but {failure_count} file(s) "
            "could not be uploaded. Try changing their names."
        )

        show_button = message.addButton(
            "Show failed files",
            QMessageBox.ButtonRole.ActionRole,
        )
        message.addButton(
            QMessageBox.StandardButton.Close
        )
        message.exec()

        if message.clickedButton() is show_button:
            self._show_failures(failures)

    def _handle_network_event(self, event):
        event_type = event.get("type")

        if event_type == "connection_status":
            self.login_status.setText(event.get("text", ""))

        elif event_type == "connected":
            self.catalog = event["catalog"]
            self.owned_file_ids = event["owned_file_ids"]

            self.peer_status.setText(
                f"Connected to the DA as Peer {event['peer_id']}"
            )
            self.stack.setCurrentWidget(self.home_page)

            failures = event.get("failures", [])
            failure_count = event.get("failures_count", len(failures))

            if failure_count:
                self._show_partial_registration(failures, failure_count)

        elif event_type == "connection_failed":
            self.login_button.setEnabled(True)
            self.register_button.setEnabled(True)
            self.login_status.setText(event.get("text", "Connection failed"))
            QMessageBox.critical(
                self,
                "Connection failed",
                event.get("text", "Could not connect to the DA."),
            )

        elif event_type == "download_status":
            self.download_status.setText(event.get("text", ""))

        elif event_type == "download_succeeded":
            self.progress_timer.stop()
            self.progress_bar.setRange(0, 1)
            self.progress_bar.setValue(1)
            self.download_status.setText("Download complete and verified.")
            QMessageBox.information(
                self,
                "Download complete",
                f"Saved {event['file_name']} in:\n{self.network.files_dir}",
            )
            self._populate_files()
            self.stack.setCurrentWidget(self.files_page)

        elif event_type == "download_failed":
            self.progress_timer.stop()
            self.progress_bar.setRange(0, 1)
            self.progress_bar.setValue(0)
            self.download_status.setText("Download failed.")
            QMessageBox.critical(
                self,
                "Download failed",
                event.get("text", "The download could not be completed."),
            )
            self.stack.setCurrentWidget(self.files_page)

        elif event_type == "background_error":
            QMessageBox.warning(
                self,
                "Network error",
                event.get("text", "A background network operation failed."),
            )

    def closeEvent(self, event):
        if self.network._busy.is_set():
            QMessageBox.information(
                self,
                "Network operation in progress",
                "Wait for the current connection or download to finish.",
            )
            event.ignore()
            return

        self.progress_timer.stop()
        self.network.shutdown()
        event.accept()


import download
from chunk_client_demo import ChunkReceiver as DiagnosticChunkReceiver

download.ChunkReceiver = DiagnosticChunkReceiver


def main():
    app = QApplication(sys.argv)
    app.setStyle("Fusion")
    app.setStyleSheet(STYLE)

    try:
        FILES_DIR.mkdir(parents=True, exist_ok=True)
        network = FileSharingNetwork(FILES_DIR)
    except OSError as error:
        QMessageBox.critical(
            None,
            "Startup failed",
            f"Could not prepare the files folder:\n{error}",
        )
        return 1

    window = FileSharingWindow(network)
    window.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())