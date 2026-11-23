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

    used_names = []

    for f in files:
        name, size, file_hash = f["file_name"], f["file_size"], f["file_hash"]
        known_hash = db_queries.get_file_by_hash(file_hash)

        if known_hash and name == known_hash["file_name"]:
            file_id = known_hash["id"]
        elif db_queries.get_file_by_name(name):
            used_names.append(name)
            continue
        else:
            file_id = db_queries.add_file(name, size, file_hash)

        if file_id not in already_held:
            db_queries.link_peer_to_file(peer_id, file_id)
            already_held.add(file_id)
    if used_names:
        """
        This response means the user logged in/up successfully,
        but one or more of the names of his files are already exists in the system,
        signing operation went successfully, but some of the files dont uploaded to the system
        and the user need's to change to each failured file it's name and it will upload (hopefully sucessfully,
        based on his choice of name) at the next time he will log into the system.
        """
        return{
            "status": "PARTIAL", "peer_id": peer_id, "failures_count": len(used_names), "failures" : used_names
        }
    return {"status": "SUCCESS", "peer_id": peer_id}


def handle_file_info_request(request):
    """
    Returns the file's size and hash, and the peers that hold it.
    """
    file_id = request.get("file_id")
    if not isinstance(file_id, int) or not file_id:
        return _error("Missing or invalid file_id")

    file_row = db_queries.get_file_by_id(file_id)
    if not file_row:
        return _error("File not found")

    holders = db_queries.get_peers_holding_file(file_row["file_id"])

    return {
        "status": "SUCCESS",
        "file_name": file_row["file_name"],
        "file_id": file_row["file_id"],
        "file_size": file_row["file_size"],
        "file_hash": file_row["file_hash"],
        "peers": [
            {
                "peer_id": p["peer_id"],
                "bandwidth": p["peer_bandwidth"],
            }
            for p in holders
        ],
    }

def handle_allocate_chunk_request(request):
    """ 
    Gets file, few chunks assigned to few different peers.
    Assigns different middlemen to each sender peer.
    Sends to each peer what file, the part of the file he needs to send, and the destination (which will be the first middleman)
    """
    file_id = request.get("file_id")
    allocations = request.get("allocations", [])

    if not isinstance(file_id, int) or not file_id:
        return {"status" : "ERROR", "message" : "Missing or invalid file_hash"}
    if not isinstance(allocations, list) or not allocations:
        return {"status": "ERROR", "message": "Allocations must be a non-empty list"}  
    file_row = db_queries.get_file_by_id(file_id)
    if not file_row:
        return {"status": "ERROR", "message": "File not found"}
    EXAMPLE_available_middlemen_ips = {
        "192.168.10.5": 9001, 
        "10.0.0.15": 9002, 
        "172.16.25.8": 9003, 
        "203.0.113.42": 9004, 
        "198.51.100.19": 9005
    }
    middlemen = list(EXAMPLE_available_middlemen_ips.items())
    if len(allocations) > len(middlemen):
        return _error("Not enough middlemen for this many allocations")

    holder_ids = {p["peer_id"] for p in db_queries.get_peers_holding_file(file_row["file_id"])}
    for alloc in allocations:
        if not isinstance(alloc, dict):
            return _error("Each allocation must be an object")
        peer_id = alloc.get("peer_id")
        start_byte = alloc.get("start_byte")
        end_byte = alloc.get("end_byte")
        if not _is_int(peer_id) or not _is_int(start_byte) or not _is_int(end_byte):
            return _error("Each allocation needs integer peer_id, start_byte and end_byte")
        if peer_id not in holder_ids:
            return _error(f"Peer {peer_id} does not hold this file")
        if not (0 <= start_byte <= end_byte < file_row["file_size"]):
            return _error(f"Invalid byte range {start_byte}-{end_byte}")

    for index, alloc in enumerate(allocations):
        chosen_middleman_ip, chosen_middleman_port = middlemen[index]

        source_task_request = {
            "action" : "SEND_CHUNK",
            "file_hash" : file_id,
            "start_byte" : alloc["start_byte"],
            "end_byte" : alloc["end_byte"],
            "destination_ip": chosen_middleman_ip, # the first middleman ip
            "destination_port" : chosen_middleman_port #for example only!!!
        }
        # Will be replaced with the send function.
        print (f"Assigning Peer {alloc['peer_id']} to send bytes {alloc['start_byte']}-{alloc['end_byte']} from file {file_id}: {file_row["file_name"]} through the first Middleman {chosen_middleman_ip}:{chosen_middleman_port}")

    return {
        "status": "SUCCESS", 
        "message": "Allocations successfully dispatched to source peers"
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
    if action == "ALLOCATE_CHUNKS":
        return handle_allocate_chunk_request(request)
    return _error("Unknown action")


# quick self test

if __name__ == "__main__":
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

    print("7. allocate chunks request (distributing file chunks to sources):")
    print(handle_request({
        "action": "ALLOCATE_CHUNKS",
        "file_name": "project_demo.txt",
        "file_hash": "abc123",
        "allocations": [
            {"peer_id": 1, "start_byte": 0, "end_byte": 5},
            {"peer_id": 2, "start_byte": 6, "end_byte": 9},
            {"peer_id": 3, "start_byte": 10, "end_byte": 12}
        ]
    }))

    print("8. bad connect requests:")
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.9", "peer_port": "abc",
                          "peer_bandwidth": 10}))
    print(handle_request({"action": "CONNECT", "peer_ip": "10.0.0.9", "peer_port": 8009,
                          "peer_bandwidth": -5}))
    print(handle_request({"action": "FILE_INFO"}))
    print(handle_request({"action": "WHAT"}))

    print("\nPeers table:", db_queries.get_all_peers())
    print("Holders of file 1 (should be 2, no duplicates):",
          len(db_queries.get_peers_holding_file(1)))