from chunk_protocol import CHUNK_SIZE, split_chunk
from pathlib import Path

DEBUG_TEST = False #Change it to True if you want to see debug tests.

def read_chunk_range(file_path, start_byte, end_byte):
    """Read an inclusive byte range from a file, up to one chunk.
    Raises ValueError for an invalid range and EOFError if the file is too short.
    """
    if (isinstance(start_byte, bool)
            or not isinstance(start_byte, int)
            or start_byte < 0):
        raise ValueError("start_byte must be a non-negative integer")

    if (isinstance(end_byte, bool)
            or not isinstance(end_byte, int)
            or end_byte < start_byte):
        raise ValueError("end_byte must be an integer greater than or equal to start_byte")

    expected_length = end_byte - start_byte + 1
    if expected_length > CHUNK_SIZE:
        raise ValueError("requested byte range exceeds CHUNK_SIZE")

    with open(file_path,"rb") as source_file:
        source_file.seek(start_byte)
        data = source_file.read(expected_length)

    if len(data) != expected_length:
        raise EOFError("file ended before the requested byte range was read")
    
    return data

def resolve_local_file_path(file_id, file_names_by_id, files_dir):
    """Resolve a file ID to a file inside the peer's files directory.
    Raises KeyError if the peer has no filename for the ID, and ValueError if
    the resolved path escapes the files directory.
    """

    if isinstance(file_id, bool) or not isinstance(file_id, int) or file_id <= 0:
        raise ValueError("file_id must be a positive integer")

    file_name = file_names_by_id.get(file_id)
    if not isinstance(file_name, str) or not file_name:
        raise KeyError(f"No local file is registered for file_id {file_id}")

    files_root = Path(files_dir).resolve()
    file_path = (files_root / file_name).resolve()

    try:
        file_path.relative_to(files_root)
    except ValueError as error:
        raise ValueError("file must be inside the files folder") from error

    if not file_path.is_file():
        raise FileNotFoundError(file_path)

    return file_path

def send_chunk(sock, destination, piece_id, data):
    """Split and send a chunk's UDP packets to the destination.
    The piece_id is included in each packet. Send errors are raised to the caller.
    """

    for packet in split_chunk(piece_id, data):
        sent = sock.sendto(packet, destination)
        if sent != len(packet):
            raise OSError("UDP socket did not send the complete packet")

def handle_send_chunk(sock, request,file_names_by_id, files_dir):
    """Handle one SEND_CHUNK request by resolving the local file, reading the
    requested range, and sending it to the destination. Returns the number of
    file bytes sent; invalid requests and I/O errors are raised to the caller.
    """

    if not isinstance(request, dict) or request.get("action") != "SEND_CHUNK":
        raise ValueError("request must be a SEND_CHUNK message")

    file_id = request.get("file_id")
    piece_id = request.get("piece_id")
    start_byte = request.get("start_byte")
    end_byte = request.get("end_byte")
    destination_ip = request.get("destination_ip")
    destination_port = request.get("destination_port")

    if isinstance(piece_id, bool) or not isinstance(piece_id, int) or not 0 <= piece_id < 2**32:
        raise ValueError("piece_id is invalid")

    for name, value in (("start_byte", start_byte), ("end_byte", end_byte)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} must be a non-negative integer")

    if start_byte != piece_id * CHUNK_SIZE:
        raise ValueError("start_byte does not match piece_id")
    if end_byte < start_byte or end_byte - start_byte + 1 > CHUNK_SIZE:
        raise ValueError("requested byte range is invalid")

    if not isinstance(destination_ip, str) or not destination_ip:
        raise ValueError("destination_ip is invalid")
    if (isinstance(destination_port, bool)
            or not isinstance(destination_port, int)
            or not 1 <= destination_port <= 65535):
        raise ValueError("destination_port is invalid")

    file_path = resolve_local_file_path(file_id, file_names_by_id, files_dir)
    data = read_chunk_range(file_path, start_byte, end_byte)
    send_chunk(sock, (destination_ip, destination_port), piece_id, data)
    return len(data)





"""
TESTS
"""
if DEBUG_TEST:
    import tempfile

    from chunk_protocol import ChunkAssembler, FRAGMENT_PAYLOAD

    def print_test(name, actual, expected):
        result = "PASS" if actual == expected else "FAIL"
        print(f"{result}: {name} | expected={expected}, actual={actual}")

    def expect_error(name, error_type, callback):
        try:
            callback()
        except error_type:
            print(f"PASS: {name}")
        except Exception as error:
            print(f"FAIL: {name} | unexpected {type(error).__name__}: {error}")
        else:
            print(f"FAIL: {name} | expected {error_type.__name__}")

    class FakeSocket:
        def __init__(self):
            self.sent_packets = []

        def sendto(self, packet, destination):
            self.sent_packets.append((packet, destination))
            return len(packet)

    with tempfile.TemporaryDirectory() as temp_dir:
        files_dir = Path(temp_dir) / "files"
        files_dir.mkdir()

        file_path = files_dir / "example.bin"
        file_data = b"x" * (FRAGMENT_PAYLOAD + 1)
        file_path.write_bytes(file_data)

        print_test(
            "inclusive byte range",
            read_chunk_range(file_path, 2, 5),
            file_data[2:6],
        )

        expect_error(
            "range extending past end of file",
            EOFError,
            lambda: read_chunk_range(file_path, len(file_data), len(file_data)),
        )

        expect_error(
            "path traversal is rejected",
            ValueError,
            lambda: resolve_local_file_path(
                8, {8: "../outside.bin"}, files_dir
            ),
        )

        fake_socket = FakeSocket()
        destination = ("127.0.0.1", 9000)
        piece_id = 0
        request = {
            "action": "SEND_CHUNK",
            "file_id": 7,
            "piece_id": piece_id,
            "start_byte": 0,
            "end_byte": len(file_data) - 1,
            "destination_ip": destination[0],
            "destination_port": destination[1],
        }

        bytes_sent = handle_send_chunk(
            fake_socket,
            request,
            {7: "example.bin"},
            files_dir,
        )

        assembler = ChunkAssembler()
        completed_chunk = None
        for packet, _ in fake_socket.sent_packets:
            result = assembler.add_packet(packet)
            if result is not None:
                completed_chunk = result

        print_test("handler returns byte count", bytes_sent, len(file_data))
        print_test(
            "all packets go to destination",
            all(address == destination for _, address in fake_socket.sent_packets),
            True,
        )
        print_test(
            "request number and data are preserved",
            completed_chunk == (piece_id, file_data),
            True,
        )

        bad_request = dict(request, start_byte=1)
        expect_error(
            "piece ID must match start byte",
            ValueError,
            lambda: handle_send_chunk(
                fake_socket, bad_request, {7: "example.bin"}, files_dir
            ),
        )

        # Additional test case with the suggested code change
        short_file_path = files_dir / "short.txt"
        short_file_path.write_bytes(b"abcdefghij")

        print_test(
            "inclusive byte range",
            read_chunk_range(short_file_path, 2, 5),
            b"cdef",
        )