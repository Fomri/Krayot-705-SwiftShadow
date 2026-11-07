import db_queries


def _error(message):
    return {"status": "ERROR", "message": message}


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def handle_connect_request(request):
    """
    Registers a peer in the database.
    If a peer with the same ip+port already exists, it is treated as a
    reconnect: its bandwidth is updated and the same peer_id is returned.
    Any files listed in the request are saved and linked to the peer.
    """
    peer_ip = request.get("peer_ip")
    peer_port = request.get("peer_port")
    peer_bandwidth = request.get("peer_bandwidth")
    files = request.get("files", [])

    # validate input - it comes from the network, so it can't be trusted
    if not isinstance(peer_ip, str) or not peer_ip:
        return _error("Missing or invalid peer_ip")
    if not _is_int(peer_port) or not (0 < peer_port < 65536):
        return _error("Missing or invalid peer_port")
    if not _is_int(peer_bandwidth) or peer_bandwidth <= 0:
        return _error("Missing or invalid peer_bandwidth")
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
    for p in db_queries.get_all_peers():
        if p["peer_ip"] == peer_ip and p["peer_port"] == peer_port:
            existing = p
            break

    if existing:
        peer_id = existing["peer_id"]
        db_queries.update_peer_bandwidth(peer_id, peer_bandwidth)
    else:
        peer_id = db_queries.add_peer(peer_ip, peer_port, peer_bandwidth)

    already_held = {row["file_id"] for row in db_queries.get_files_held_by_peer(peer_id)}

    for f in files:
        known = db_queries.get_file_by_name(f["file_name"])
        if known:
            file_id = known["file_id"]
        else:
            file_id = db_queries.add_file(f["file_name"], f["file_size"], f["file_hash"])
        if file_id not in already_held:
            db_queries.link_peer_to_file(peer_id, file_id)
            already_held.add(file_id)

    return {"status": "SUCCESS", "peer_id": peer_id}


def handle_file_info_request(request):
    """
    Returns the file's size and hash, and the peers that hold it.
    """
    file_name = request.get("file_name")
    if not isinstance(file_name, str) or not file_name:
        return _error("Missing or invalid file_name")

    file_row = db_queries.get_file_by_name(file_name)
    if not file_row:
        return _error("File not found")

    holders = db_queries.get_peers_holding_file(file_row["file_id"])

    return {
        "status": "SUCCESS",
        "file_name": file_row["file_name"],
        "file_size": file_row["file_size"],
        "file_hash": file_row["file_hash"],
        "peers": [
            {
                "peer_id": p["peer_id"],
                "ip": p["peer_ip"],
                "port": p["peer_port"],
                "bandwidth": p["peer_bandwidth"],
            }
            for p in holders
        ],
    }


def handle_request(request):
    """
    Routes a request dict to the right handler by its "action" field.
    """
    action = request.get("action") if isinstance(request, dict) else None
    if action == "CONNECT":
        return handle_connect_request(request)
    if action == "FILE_INFO":
        return handle_file_info_request(request)
    return _error("Unknown action")


# quick self test

if __name__ == "__main__":
    import os

    if os.path.exists(db_queries.DB_PATH):
        os.remove(db_queries.DB_PATH)
    db_queries.init_db()

    file_a = {"file_name": "project_demo.txt", "file_size": 10, "file_hash": "abc123"}

    print("1. holder connects with a file:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.1", "peer_port": 8001,
                          "peer_bandwidth": 50, "files": [file_a]}))

    print("2. second holder, same file:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.2", "peer_port": 8002,
                          "peer_bandwidth": 30, "files": [file_a]}))

    print("3. target connects with no files:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.3", "peer_port": 8003,
                          "peer_bandwidth": 20}))

    print("4. first holder reconnects (same id, bandwidth updated, no duplicates):")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.1", "peer_port": 8001,
                          "peer_bandwidth": 55, "files": [file_a]}))

    print("5. file info:")
    print(handle_request({"action": "FILE_INFO", "file_name": "project_demo.txt"}))

    print("6. file info, unknown file:")
    print(handle_request({"action": "FILE_INFO", "file_name": "nope.txt"}))

    print("7. bad connect requests:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.9", "peer_port": "abc",
                          "peer_bandwidth": 10}))
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.9", "peer_port": 8009,
                          "peer_bandwidth": -5}))
    print(handle_request({"action": "FILE_INFO"}))
    print(handle_request({"action": "WHAT"}))

    print("\nPeers table:", db_queries.get_all_peers())
    print("Holders of file 1 (should be 2, no duplicates):",
          len(db_queries.get_peers_holding_file(1)))