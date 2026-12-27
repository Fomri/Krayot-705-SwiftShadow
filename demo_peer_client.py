import argparse
import copy
import fcntl
import hashlib
import json
import os
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import chunk_source
import download
import peer_client as peer_client_module
from chunk_client import request_file_info
from chunk_protocol import CHUNK_SIZE, split_chunk
from peer_client import PeerClient


ROOT = Path(__file__).resolve().parent
TESTS_DIR = ROOT / "Tests"
PEER_DIRS = {
    1: TESTS_DIR / "Peer A files",
    2: TESTS_DIR / "Peer B files",
    3: TESTS_DIR / "Peer C files",
}
FILE_NAME = "Example.jpg"
OUTPUT_PATH = PEER_DIRS[1] / FILE_NAME
CONFIG_PATH = ROOT / "demo_peer_config.json"
CONFIG_LOCK_PATH = ROOT / ".demo_peer_config.lock"
LOG_PATH = ROOT / "demo_peer_A.log"
PIECE_TIMEOUT = 15.0
DA_REQUEST_TIMEOUT = 5.0

TEST_NAMES = {
    1: "successful transfer with B faster than C",
    2: "Peer C timeout and retry through Peer B",
    3: "corrupted data from Peer C and hash mismatch",
}

DEFAULT_CONFIG = {
    "available_peer_id": 1,
    "current_test": 0,
    "active_run": None,
}


class TeeStdout:
    def __init__(self, console, file):
        self.console = console
        self.file = file
        self.lock = threading.Lock()

    def write(self, text):
        with self.lock:
            self.console.write(text)
            self.file.write(text)
            self.console.flush()
            self.file.flush()
        return len(text)

    def flush(self):
        with self.lock:
            self.console.flush()
            self.file.flush()


@contextmanager
def _config_lock():
    with CONFIG_LOCK_PATH.open("a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _read_config_unlocked():
    if not CONFIG_PATH.exists():
        return copy.deepcopy(DEFAULT_CONFIG)

    try:
        config = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Could not read {CONFIG_PATH}; use --reset-config after "
            "stopping all demo peers."
        ) from error

    if not isinstance(config, dict) or not {
        "available_peer_id",
        "current_test",
        "active_run",
    } <= config.keys():
        raise RuntimeError(
            f"{CONFIG_PATH} has an invalid structure; use --reset-config "
            "after stopping all demo peers."
        )
    return config


def _write_config_unlocked(config):
    temporary_path = CONFIG_PATH.with_name(
        f".{CONFIG_PATH.name}.{os.getpid()}.tmp"
    )
    temporary_path.write_text(
        json.dumps(config, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary_path, CONFIG_PATH)


def read_config():
    with _config_lock():
        return _read_config_unlocked()


def update_config(update):
    with _config_lock():
        config = _read_config_unlocked()
        update(config)
        _write_config_unlocked(config)


def reset_config():
    def set_defaults(config):
        config.clear()
        config.update(copy.deepcopy(DEFAULT_CONFIG))

    update_config(set_defaults)


def choose_test():
    print("Choose the live transfer test:")
    for test_id, description in TEST_NAMES.items():
        print(f"  {test_id}. {description}")

    while True:
        answer = input("Test number: ").strip()
        if answer.isdigit() and int(answer) in TEST_NAMES:
            return int(answer)
        print("Enter 1, 2, or 3.")


def get_run_assignment():
    config = read_config()

    if config["active_run"] is None:
        if config["available_peer_id"] != 1:
            raise RuntimeError(
                "The peer configuration is incomplete. Stop all demo peers "
                "and run: python demo_peer_client.py --reset-config"
            )

        test_id = choose_test()
        run = {
            "run_id": uuid.uuid4().hex,
            "test_id": test_id,
            "ready": False,
            "peers": {},
            "bytes_sent": {"2": 0, "3": 0},
        }

        def start_run(current):
            if current["active_run"] is not None:
                raise RuntimeError(
                    "Another demo process started at the same time. "
                    "Run the peers one at a time."
                )
            current["current_test"] = test_id
            current["active_run"] = run

        update_config(start_run)
        config = read_config()

    run = config["active_run"]
    if not isinstance(run, dict) or run.get("test_id") not in TEST_NAMES:
        raise RuntimeError(
            "The active demo state is invalid. Stop all demo peers and run "
            "python demo_peer_client.py --reset-config."
        )

    peer_id = config["available_peer_id"]
    if peer_id not in PEER_DIRS:
        raise RuntimeError(
            f"Invalid available_peer_id {peer_id} in {CONFIG_PATH}"
        )
    if str(peer_id) in run.get("peers", {}):
        raise RuntimeError(
            f"Peer ID {peer_id} is already connected for this run. "
            "Do not start a duplicate process."
        )

    return peer_id, run["test_id"], run["run_id"]


def mark_peer_ready(peer_id, run_id, address):
    def update(config):
        run = config.get("active_run")
        if not isinstance(run, dict) or run.get("run_id") != run_id:
            raise RuntimeError("The demo run changed while a peer was connecting")
        if config["available_peer_id"] != peer_id:
            raise RuntimeError(
                f"Expected Peer {config['available_peer_id']}, not Peer {peer_id}"
            )

        run["peers"][str(peer_id)] = {
            "ready": True,
            "address": [address[0], address[1]],
        }

        if peer_id < 3:
            config["available_peer_id"] = peer_id + 1
            return

        if set(run["peers"]) != {"1", "2", "3"}:
            raise RuntimeError("All three peers must be ready before starting")

        config["available_peer_id"] = 1
        config["current_test"] = 0
        run["ready"] = True

    update_config(update)


def get_run_snapshot(run_id):
    config = read_config()
    run = config.get("active_run")
    if not isinstance(run, dict) or run.get("run_id") != run_id:
        return None
    return copy.deepcopy(run)


def add_sent_bytes(run_id, peer_id, byte_count):
    def update(config):
        run = config.get("active_run")
        if not isinstance(run, dict) or run.get("run_id") != run_id:
            return
        key = str(peer_id)
        run["bytes_sent"][key] = run["bytes_sent"].get(key, 0) + byte_count

    update_config(update)


def finish_run(run_id):
    def update(config):
        run = config.get("active_run")
        if isinstance(run, dict) and run.get("run_id") == run_id:
            config.clear()
            config.update(copy.deepcopy(DEFAULT_CONFIG))

    update_config(update)


class DemoPeer:
    def __init__(self, peer_id, test_id, run_id):
        self.peer_id = peer_id
        self.test_id = test_id
        self.run_id = run_id
        self.peer = None
        self.file_id = None
        self.stop_event = threading.Event()
        self.punch_thread = None
        self.original_stdout = None
        self.log_file = None
        self.closed = False
        self.original_send_handler = peer_client_module.handle_send_chunk
        self.original_prepare_download = download.prepare_download
        self.original_make_on_chunk = download.make_on_chunk

    def log(self, message):
        print(message, flush=True)

    def _enable_peer_a_log(self):
        self.log_file = LOG_PATH.open("w", encoding="utf-8")
        self.original_stdout = sys.stdout
        sys.stdout = TeeStdout(self.original_stdout, self.log_file)
        self.log("SwiftShadow Peer A live-download demo")
        self.log(f"Selected test {self.test_id}: {TEST_NAMES[self.test_id]}")

    def _restore_peer_a_log(self):
        if self.original_stdout is not None:
            sys.stdout = self.original_stdout
            self.original_stdout = None
        if self.log_file is not None:
            self.log_file.close()
            self.log_file = None

    def _load_file(self):
        peer_b_file = PEER_DIRS[2] / FILE_NAME
        peer_c_file = PEER_DIRS[3] / FILE_NAME
        if not peer_b_file.is_file() or not peer_c_file.is_file():
            raise FileNotFoundError(
                f"Expected {FILE_NAME} in both Peer B files and Peer C files"
            )

        b_data = peer_b_file.read_bytes()
        c_data = peer_c_file.read_bytes()
        if b_data != c_data:
            raise ValueError(
                "Peer B and Peer C must start with identical Example.jpg files"
            )

        return b_data, hashlib.sha256(b_data).hexdigest()

    def _connect(self, file_data, file_hash):
        files = []
        if self.peer_id in (2, 3):
            files = [{
                "file_name": FILE_NAME,
                "file_size": len(file_data),
                "file_hash": file_hash,
            }]

        self.peer = PeerClient(peer_id=self.peer_id, files=files)

        original_discover = peer_client_module.discover_public_address
        peer_client_module.discover_public_address = (
            lambda sock, *_args: ("127.0.0.1", sock.getsockname()[1])
        )
        try:
            address = self.peer.register(timeout=15)
        finally:
            peer_client_module.discover_public_address = original_discover

        if address is None:
            raise ConnectionError(
                f"Peer {self.peer_id} could not connect to the DA: "
                f"{self.peer.last_error}"
            )
        self.log(f"Peer {self.peer_id} connected to the DA at {address}")

        entry = next(
            (
                item
                for item in self.peer.file_catalog
                if item.get("file_name") == FILE_NAME
            ),
            None,
        )
        if entry is not None:
            self.file_id = entry["file_id"]
        elif self.peer_id in (2, 3):
            raise RuntimeError(
                f"The DA did not register {FILE_NAME} for Peer {self.peer_id}."
            )

        return address

    def _start_source_service(self):
        if self.peer_id not in (2, 3):
            return

        source_dir = PEER_DIRS[self.peer_id]
        self.peer.start_chunk_service(
            {self.file_id: FILE_NAME},
            source_dir,
        )
        self._install_source_behavior()
        self.punch_thread = threading.Thread(
            target=self._wait_for_punches,
            daemon=True,
        )
        self.punch_thread.start()
        self.log(
            f"Peer {self.peer_id} is serving {FILE_NAME} and waiting for "
            "hole-punch requests."
        )

    def _wait_for_punches(self):
        while not self.stop_event.is_set():
            address = self.peer.wait_for_punch(timeout=0.5)
            if address is not None:
                self.log(
                    f"Peer {self.peer_id} established a UDP hole punch "
                    f"with {address}."
                )

    def _install_source_behavior(self):
        def send_chunk(sock, destination, piece_id, data):
            payload = data

            if self.test_id == 3 and self.peer_id == 3 and payload:
                corrupted = bytearray(payload)
                corrupted[0] ^= 0x01
                payload = bytes(corrupted)
                self.log(
                    f"Peer C intentionally corrupted piece {piece_id}."
                )

            delay = 0.0
            if self.test_id == 1:
                delay = 0.00005 if self.peer_id == 2 else 0.00015

            for packet in split_chunk(piece_id, payload):
                sent = sock.sendto(packet, destination)
                if sent != len(packet):
                    raise OSError("UDP socket did not send a complete fragment")
                if delay:
                    time.sleep(delay)

        def handle_send_chunk(sock, request, file_names_by_id, files_dir):
            if self.test_id == 2 and self.peer_id == 3:
                self.log(
                    f"Peer C intentionally ignored piece "
                    f"{request.get('piece_id')} for the timeout test."
                )
                return 0

            byte_count = self.original_send_handler(
                sock,
                request,
                file_names_by_id,
                files_dir,
            )
            add_sent_bytes(self.run_id, self.peer_id, byte_count)
            self.log(
                f"Peer {self.peer_id} sent piece {request['piece_id']} "
                f"({byte_count} bytes)."
            )
            return byte_count

        chunk_source.send_chunk = send_chunk
        peer_client_module.handle_send_chunk = handle_send_chunk

    def _record_ready(self, address):
        mark_peer_ready(self.peer_id, self.run_id, address)
        snapshot = get_run_snapshot(self.run_id)
        if snapshot and snapshot["ready"]:
            self.log(
                "All three peers are ready. The config has reset its next "
                "peer ID and test selection for the next run."
            )

    def _request_file_info(self):
        if self.file_id is None:
            self.log(f"The DA did not advertise {FILE_NAME}.")
            return None

        response = request_file_info(
            self.peer.da,
            self.file_id,
            timeout=DA_REQUEST_TIMEOUT,
        )
        if response is None:
            self.log("The DA did not answer FILE_INFO.")
            return None
        if response.get("status") != "SUCCESS":
            self.log(
                f"FILE_INFO failed: "
                f"{response.get('message', 'unknown DA error')}"
            )
            return None
        return response

    def _show_menu(self):
        info = self._request_file_info()

        if self.peer_id in (2, 3):
            self.log("You already hold all files currently in this demo network.")
        elif info is not None:
            holders = [
                entry.get("peer_id")
                for entry in info.get("peers", [])
            ]
            if holders:
                self.log(f"Available file: {FILE_NAME}, holders: {holders}")
            else:
                self.log(f"{FILE_NAME} has no available holder right now.")

        self.log("1. Request file")
        self.log("2. Exit")

    def _punch_to_source(self, source_peer_id):
        address = self.peer.request_punch(
            source_peer_id,
            timeout=20,
        )
        if address is None:
            raise ConnectionError(
                f"Hole punching to Peer {source_peer_id} failed: "
                f"{self.peer.last_error}"
            )
        self.log(f"Hole punch established with Peer {source_peer_id}: {address}")
        return address

    def _prepare_logged_download(self, da_client, file_id, target_peer_id):
        plan = self.original_prepare_download(
            da_client,
            file_id,
            target_peer_id,
        )

        available = set(plan["piece_sources"].values())
        if not {2, 3} <= available:
            raise RuntimeError(
                f"Both source Peers B=2 and C=3 must be available; "
                f"DA returned {sorted(available)}"
            )

        piece_ids = sorted(plan["piece_sources"])
        plan["piece_sources"] = {
            piece_id: (2 if index % 2 == 0 else 3)
            for index, piece_id in enumerate(piece_ids)
        }

        self.log("Initial piece assignment:")
        for piece_id, source_peer_id in plan["piece_sources"].items():
            self.log(f"  Piece {piece_id} -> Peer {source_peer_id}")
        self.log(
            "The scheduler may reassign pending pieces when a source becomes "
            "free; Test 1 uses different fragment pacing to create the 6/2 split."
        )
        return plan

    def _make_logging_callback(self, output_file, file_size, next_request_queue):
        callback = self.original_make_on_chunk(
            output_file,
            file_size,
            next_request_queue,
        )

        def on_chunk(peer_id, piece_id, data):
            callback(peer_id, piece_id, data)
            self.log(
                f"Piece {piece_id} received from Peer {peer_id} and written "
                f"({len(data)} bytes)."
            )

        return on_chunk

    def _run_download(self, source_addresses):
        download.prepare_download = self._prepare_logged_download
        download.make_on_chunk = self._make_logging_callback
        try:
            return download.download_file(
                peer=self.peer,
                file_id=self.file_id,
                output_path=OUTPUT_PATH,
                source_addresses=source_addresses,
                piece_timeout=PIECE_TIMEOUT,
                da_request_timeout=DA_REQUEST_TIMEOUT,
                max_attempts_per_peer=1,
            )
        finally:
            download.prepare_download = self.original_prepare_download
            download.make_on_chunk = self.original_make_on_chunk

    def _get_sent_bytes(self):
        run = get_run_snapshot(self.run_id)
        if run is None:
            return {"2": 0, "3": 0}
        return run.get("bytes_sent", {"2": 0, "3": 0})

    def _wait_for_sender_stats(self, file_size):
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            counts = self._get_sent_bytes()
            if sum(counts.values()) >= file_size:
                return counts
            time.sleep(0.05)
        return self._get_sent_bytes()

    def _log_hash_prefixes(self, expected_hash, received_hash):
        self.log(f"Expected hash prefix: {expected_hash[:5]}")
        self.log(f"Received hash prefix: {received_hash[:5]}")

    def _finish_download(self, file_info, source_addresses):
        expected_hash = file_info["file_hash"]
        expected_size = file_info["file_size"]
        self.log(f"Starting Test {self.test_id}: {TEST_NAMES[self.test_id]}")
        self.log(f"File size: {expected_size} bytes")
        self.log(f"Expected hash prefix: {expected_hash[:5]}")

        if OUTPUT_PATH.exists():
            self.log(f"Removing previous output file: {OUTPUT_PATH}")
            OUTPUT_PATH.unlink()

        try:
            result_path = self._run_download(source_addresses)
        except ValueError as error:
            if (
                self.test_id != 3
                or "SHA-256 does not match FILE_INFO" not in str(error)
            ):
                raise

            if not OUTPUT_PATH.is_file():
                raise RuntimeError(
                    "Hash validation failed, but the output file was not "
                    "available for inspecting its received hash."
                ) from error

            received_hash = hashlib.sha256(
                OUTPUT_PATH.read_bytes()
            ).hexdigest()
            self._log_hash_prefixes(expected_hash, received_hash)
            counts = self._wait_for_sender_stats(expected_size)
            self.log(f"Peer B transferred {counts.get('2', 0)} bytes total.")
            self.log(f"Peer C transferred {counts.get('3', 0)} bytes total.")
            OUTPUT_PATH.unlink()
            self.log("The corrupted output was rejected and deleted.")
            return

        received_hash = hashlib.sha256(result_path.read_bytes()).hexdigest()
        self._log_hash_prefixes(expected_hash, received_hash)

        if received_hash != expected_hash:
            result_path.unlink(missing_ok=True)
            raise RuntimeError(
                "download_file returned success with a mismatched SHA-256."
            )

        counts = self._wait_for_sender_stats(expected_size)
        self.log(f"Peer B transferred {counts.get('2', 0)} bytes total.")
        self.log(f"Peer C transferred {counts.get('3', 0)} bytes total.")

        if self.test_id == 1:
            target_b = min(6 * CHUNK_SIZE, expected_size)
            target_c = expected_size - target_b
            self.log(
                f"Test 1 target: B about {target_b} bytes, "
                f"C about {target_c} bytes."
            )
            if sum(counts.values()) < expected_size:
                raise RuntimeError(
                    "Sender statistics did not account for the whole file."
                )
            if (
                abs(counts.get("2", 0) - target_b) > CHUNK_SIZE
                or abs(counts.get("3", 0) - target_c) > CHUNK_SIZE
            ):
                raise RuntimeError(
                    "The transfer completed, but the measured B/C split "
                    "was not close to the requested 6/2 MiB. See the log."
                )
        elif self.test_id == 2:
            if (
                counts.get("3", 0) != 0
                or counts.get("2", 0) != expected_size
            ):
                raise RuntimeError(
                    "The timeout test expected Peer B to send the whole file "
                    "and Peer C to send none."
                )
        elif self.test_id == 3:
            raise RuntimeError(
                "The corruption test unexpectedly produced a matching hash."
            )

        result_path.unlink()
        self.log("Transfer succeeded and the downloaded test file was deleted.")

    def _request_example(self):
        info = self._request_file_info()
        if info is None:
            return

        holders = {
            entry.get("peer_id")
            for entry in info.get("peers", [])
        }
        if not holders:
            self.log(
                "No available holder for Example.jpg. No download was started."
            )
            return
        if not {2, 3} <= holders:
            self.log(
                "This demo test needs both Peer B=2 and Peer C=3 online. "
                f"Current holders: {sorted(holders)}"
            )
            return

        run = get_run_snapshot(self.run_id)
        if run is None or not run.get("ready"):
            self.log("Waiting for all three peers to finish connecting.")
            return

        expected_hash = hashlib.sha256(
            (PEER_DIRS[2] / FILE_NAME).read_bytes()
        ).hexdigest()
        if info.get("file_hash") != expected_hash:
            raise ValueError(
                "The live DA's Example.jpg hash does not match the local "
                "Peer B and Peer C files."
            )

        source_addresses = {
            2: self._punch_to_source(2),
            3: self._punch_to_source(3),
        }
        self._finish_download(info, source_addresses)
        finish_run(self.run_id)
        self.log("Demo config reset to its default state.")
        input("Press Enter to exit Peer A.")

    def menu(self):
        while True:
            self._show_menu()
            choice = input("Select 1 or 2: ").strip()

            if choice == "2":
                if self.peer_id == 1:
                    finish_run(self.run_id)
                return

            if choice != "1":
                self.log("Enter 1 or 2.")
                continue

            if self.peer_id != 1:
                self.log("You already hold the only file in this demo.")
                continue

            try:
                self._request_example()
                if get_run_snapshot(self.run_id) is None:
                    return
            except Exception as error:
                self.log(f"Download/demo failed: {type(error).__name__}: {error}")
                if OUTPUT_PATH.exists():
                    OUTPUT_PATH.unlink()
                finish_run(self.run_id)
                input("Press Enter to exit Peer A.")
                return

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.stop_event.set()
        if self.punch_thread is not None:
            self.punch_thread.join(timeout=2.0)
        try:
            if self.peer is not None:
                self.peer.close()
        finally:
            self._restore_peer_a_log()

    def run(self):
        if self.peer_id == 1:
            self._enable_peer_a_log()
            PEER_DIRS[1].mkdir(parents=True, exist_ok=True)
            if OUTPUT_PATH.exists():
                self.log(f"Deleting old Peer A test file: {OUTPUT_PATH}")
                OUTPUT_PATH.unlink()

        file_data, file_hash = self._load_file()
        address = self._connect(file_data, file_hash)
        self._start_source_service()
        self._record_ready(address)

        if self.peer_id == 1:
            self.log(
                "Peer A is ready. Start Peer B and Peer C in separate "
                "terminals, then request Example.jpg here."
            )
        else:
            self.log(
                f"Peer {self.peer_id} is ready. Leave this process running "
                "while Peer A performs the transfer."
            )

        try:
            self.menu()
        finally:
            self.close()


def main():
    parser = argparse.ArgumentParser(description="Three-process SwiftShadow demo")
    parser.add_argument(
        "--reset-config",
        action="store_true",
        help="Reset the demo JSON config; use only after stopping all demo peers",
    )
    args = parser.parse_args()

    if args.reset_config:
        reset_config()
        print(f"Reset demo config: {CONFIG_PATH}")
        return

    peer_id, test_id, run_id = get_run_assignment()
    print(f"Starting Peer {peer_id}; selected test is {test_id}.")

    app = DemoPeer(peer_id, test_id, run_id)
    try:
        app.run()
    except KeyboardInterrupt:
        print("\nDemo peer interrupted.")
    finally:
        app.close()


if __name__ == "__main__":
    main()
