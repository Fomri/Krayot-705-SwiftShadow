import legacy_db_queries
import json
from chunk_protocol import CHUNK_SIZE


def _error(message):
    return {"status": "ERROR", "message": message}


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def handle_connect_request(request):
    """
    Registers a peer in the database.
    If a peer with the same ip+port already exists, it is treated as a
    reconnect: the same peer_id is returned.
    Any files listed in the request are saved and linked to the peer.
    """
    peer_ip = request.get("peer_ip")
    peer_port = request.get("peer_port")
    files = request.get("files", [])

    # validate input - it comes from the network, so it can't be trusted
    if not isinstance(peer_ip, str) or not peer_ip:
        return _error("Missing or invalid peer_ip")
    if not _is_int(peer_port) or not (0 < peer_port < 65536):
        return _error("Missing or invalid peer_port")
    if not isinstance(files, list):
        return _error("files must be a list")

    for f in files:
        if (not isinstance(f, dict)
                or not isinstance(f.get("file_name"), str) or not f["file_name"]
                or not _is_int(f.get("file_size")) or f["file_size"] < 0
                or not isinstance(f.get("file_hash"), str) or not f["file_hash"]):
            return _error("Invalid file entry (needs file_name, file_size, file_hash)")

    # reconnect check
    existing = None
    for p in legacy_db_queries.get_all_peers():
        if p["peer_ip"] == peer_ip and p["peer_port"] == peer_port:
            existing = p
            break

    if existing:
        peer_id = existing["peer_id"]
    else:
        peer_id = legacy_db_queries.add_peer(peer_ip, peer_port)

    already_held = {row["file_id"] for row in legacy_db_queries.get_files_held_by_peer(peer_id)}

    used_names = []

    for f in files:
        name, size, file_hash = f["file_name"], f["file_size"], f["file_hash"]
        known_hash = legacy_db_queries.get_file_by_hash(file_hash)

        if known_hash and name == known_hash["file_name"]:
            file_id = known_hash["file_id"]
        elif legacy_db_queries.get_file_by_name(name):
            used_names.append(name)
            continue
        else:
            file_id = legacy_db_queries.add_file(name, size, file_hash)

        if file_id not in already_held:
            legacy_db_queries.link_peer_to_file(peer_id, file_id)
            already_held.add(file_id)
    file_list = [
        {
            "file_id": file_row["file_id"],
            "file_name": file_row["file_name"],
        }
        for file_row in sorted(
            legacy_db_queries.get_all_files(), key=lambda row: row["file_id"]
        )
    ]
    response = {
        "status": "PARTIAL" if used_names else "SUCCESS",
        "peer_id": peer_id,
        "files": file_list,
    }

    if used_names:
        response["failures_count"] = len(used_names)
        response["failures"] = used_names

    return response


def handle_file_info_request(request):
    """
    Returns the file's size and hash, and the peers that hold it.
    """
    file_id = request.get("file_id")
    if not _is_int(file_id) or file_id<=0:
        return _error("Missing or invalid file_id")

    file_row = legacy_db_queries.get_file_by_id(file_id)
    if not file_row:
        return _error("File not found")

    holders = legacy_db_queries.get_peers_holding_file(file_row["file_id"])

    return {
        "status": "SUCCESS",
        "file_name": file_row["file_name"],
        "file_id": file_row["file_id"],
        "file_size": file_row["file_size"],
        "file_hash": file_row["file_hash"],
        "peers": [
            {
                "peer_id": p["peer_id"],
            }
            for p in holders
        ],
    }

def handle_chunk_request(request, forward=None, get_destination=None):
    """
    The target asks for ONE piece (1 MB) of a file from ONE
    source peer. The DA checks the request and forwards a SEND_CHUNK message to
    that source peer.

    request: {"action": "REQUEST_CHUNK", "peer_id": <target>, "file_id": ...,
              "piece_id": ..., "source_peer_id": ...}
    """
    target_id = request.get("peer_id")
    file_id = request.get("file_id")
    piece_id = request.get("piece_id")
    source_id = request.get("source_peer_id")

    if not _is_int(target_id) or target_id <= 0:
        return _error("Missing or invalid peer_id")
    if not _is_int(file_id) or file_id <= 0:
        return _error("Missing or invalid file_id")
    if not _is_int(piece_id) or piece_id < 0:
        return _error("Missing or invalid piece_id")
    if not _is_int(source_id) or source_id <= 0:
        return _error("Missing or invalid source_peer_id")
    if source_id == target_id:
        return _error("A peer cannot request a chunk from itself")

    if not legacy_db_queries.get_peer_by_id(target_id):
        return _error("Unknown peer_id")
    file_row = legacy_db_queries.get_file_by_id(file_id)
    if not file_row:
        return _error("File not found")
    holder_ids = {p["peer_id"] for p in legacy_db_queries.get_peers_holding_file(file_id)}
    if source_id not in holder_ids:
        return _error(f"Peer {source_id} does not hold this file")

    # the DA computes the byte range itself, so a peer cannot ask for anything else
    start_byte = piece_id * CHUNK_SIZE
    if start_byte >= file_row["file_size"]:
        return _error("piece_id is beyond the end of the file")
    end_byte = min(start_byte + CHUNK_SIZE, file_row["file_size"]) - 1

    destination = get_destination(target_id) if get_destination else None
    if get_destination and destination is None:
        return _error("No destination for this chunk")

    message = {
        "action": "SEND_CHUNK",
        "file_id": file_id,
        "piece_id": piece_id,
        "start_byte": start_byte,
        "end_byte": end_byte,
    }
    if destination is not None:
        message["destination_ip"], message["destination_port"] = destination
    # the message never contains the target's peer_id

    if forward is None:
        return _error("No way to deliver the request to the source peer")
    try:
        delivered = forward(source_id, message)
    except Exception as e:
        return _error(f"Could not deliver the request to peer {source_id}: {e}")
    if delivered is False:
        return _error(f"Could not deliver the request to peer {source_id}")

    return {"status": "SUCCESS", "action": "CHUNK_REQUESTED",
            "piece_id": piece_id, "source_peer_id": source_id}


def get_destination(target_peer_id):
    #gets peer id, retrieving from the db his ip and port and returning it.
    peer = legacy_db_queries.get_peer_by_id(target_peer_id)
    if peer is None:
        return None
    return peer["peer_ip"], peer["peer_port"]

def handle_request(request, forward=None, get_destination=get_destination):
    """
    Routes a request dict to the right handler by its "action" field.
    forward / get_destination are only used by REQUEST_CHUNK (see handle_chunk_request).
    """
    action = request.get("action") if isinstance(request, dict) else None
    if action == "CONNECT":
        return handle_connect_request(request)
    if action == "FILE_INFO":
        return handle_file_info_request(request)
    if action == "REQUEST_CHUNK":
        return handle_chunk_request(request, forward, get_destination)
    return _error("Unknown action")

def make_forward(server_socket):
    def forward(source_peer_id, message):
        peer = legacy_db_queries.get_peer_by_id(source_peer_id)
        if peer is None:
            return False
        destination = (peer["peer_ip"], peer["peer_port"])
        server_socket.sendto(
            json.dumps(message).encode("utf-8"),
            destination
        )
        return True
    return forward

# quick self test

if __name__ == "__main__":
    file_a = {"file_name": "project_demo.txt", "file_size": 10, "file_hash": "abc123"}
    file_conflict_name = {"file_name": "project_demo.txt", "file_size": 25, "file_hash": "def456"}
    file_new = {"file_name": "notes.txt", "file_size": 15, "file_hash": "ghi789"}

    print("1. holder connects with a file:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.1", "peer_port": 8001,
                          "files": [file_a]}))

    print("2. second holder, same file:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.2", "peer_port": 8002,
                          "files": [file_a]}))

    print("3. target connects with no files:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.3", "peer_port": 8003}))

    print("4. first holder reconnects (same id, no duplicates):")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.1", "peer_port": 8001,
                          "files": [file_a]}))

    print("5. partial connect (one file has already-used name, one is new):")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.4", "peer_port": 8004,
                          "files": [file_conflict_name, file_new]}))

    print("6. file info (existing file):")
    print(handle_request({"action": "FILE_INFO", "file_id": 1}))

    print("7. file info, unknown file:")
    print(handle_request({"action": "FILE_INFO", "file_id": 999}))

    print("8. allocate chunks request (distributing file chunks to sources):")
    print(handle_request({
        "action": "REQUEST_CHUNK",
        "peer_id": 3,
        "file_id": 1,
        "piece_id": 0, "source_peer_id": 1},
        forward=lambda peer_id, message: print(f"  (would send to peer {peer_id}: {message})"),
        get_destination=lambda target_id: ("10.0.0.3", 8003)))

    print("9. bad requests:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.9", "peer_port": "abc"}))
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.9", "peer_port": 8009}))
    print(handle_request({"action": "FILE_INFO"}))
    print(handle_request({"action": "WHAT"}))

    print("\nPeers table:", legacy_db_queries.get_all_peers())
    print("Holders of file 1 (should be 2, no duplicates):",
          len(legacy_db_queries.get_peers_holding_file(1)))