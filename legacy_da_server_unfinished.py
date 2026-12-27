"""
Server side of the UDP hole punching mechanism.
Part of the DA / STUN component.

HOW THE PUBLIC ADDRESS IS FOUND
  The DA cannot see a peer's public UDP address by itself: the peer talks to the
  DA over TCP, and the router gives a UDP socket a different public port than a
  TCP connection. So every peer asks a Google STUN server, from the UDP socket
  it will use for punching (see google_stun.py), and REPORTS the answer to the DA.
  The DA saves it and passes it to the peers that need to connect to this peer.

PROTOCOL - every message is a JSON object:

  Peer -> DA   {"action": "STUN_REGISTER", "peer_id": 5,
                "public_ip": "84.1.2.3", "public_port": 40123}
  DA   -> Peer {"status": "SUCCESS", "action": "STUN_REGISTER",
                "public_ip": "84.1.2.3", "public_port": 40123}
      A peer can send this again from time to time to refresh its address.

  Peer A -> DA {"action": "PUNCH_REQUEST", "peer_id": 5, "target_peer_id": 8}
  DA -> A      {"status": "SUCCESS", "action": "PUNCH_START", "peer_id": 8,
                "peer_ip": "...", "peer_port": ...}      (B's public address)
  DA -> B      {"status": "SUCCESS", "action": "PUNCH_START", "peer_id": 5,
                "peer_ip": "...", "peer_port": ...}      (A's public address)
      The DA sends both messages at the same moment. Each side then starts
      sending packets to the other side's public address (see
      peer_client.py). Each outgoing packet opens a hole in the sender's
      router, so the packets of the other side can come in.

  DA -> Peer   {"status": "ERROR", "message": "..."}     (for any bad request)

FLOW:
  1. A and B ask Google STUN for their public address and send STUN_REGISTER.
  2. A sends PUNCH_REQUEST for B.
  3. The DA sends PUNCH_START to both.
  4. A and B send PUNCH packets to each other every 0.5 seconds.
     A side that receives a PUNCH answers with PUNCH_ACK.
  5. A side that receives PUNCH_ACK knows the path works in both directions.
  6. To keep the hole open, a peer sends a small KEEPALIVE packet to the other
     side from time to time (PeerClient.start_keepalive).

IMPORTANT: a peer must use the SAME UDP socket for Google STUN and for the other
peer, because the router gives a different public port to each new socket.

NOTE: here the messages travel over UDP between the peer and the DA, to keep the
code simple to test. The message format does not depend on that, so the same
handle_stun_message can be used when the DA talks to the peers over TCP.
In that case PUNCH_START goes to each peer over its own connection.

Known limitations: the registered addresses are kept in memory only; the DA
trusts the address the peer reports and does not authenticate peer_id; symmetric
NAT routers cannot be punched with this method.
"""

import ipaddress
import json
import socket

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5001
MAX_PACKET_SIZE = 4096


def _error(message):
    return {"status": "ERROR", "message": message}


def _is_positive_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _is_valid_address(ip, port):
    if not isinstance(ip, str) or not _is_positive_int(port) or port > 65535:
        return False
    try:
        ipaddress.IPv4Address(ip)
    except ValueError:
        return False
    return True


def handle_stun_message(message, address, endpoints):
    """
    Handles one message that arrived from 'address' (ip, port).
    'endpoints' maps peer_id -> {"public": (ip, port) reported by the peer,
                                 "contact": (ip, port) the peer's packets came from}
    and is updated here.
    Returns a list of (response dict, destination address) to send.
    Does not touch sockets, so it can be tested on its own.
    """
    if not isinstance(message, dict):
        return [(_error("Message must be a JSON object"), address)]

    action = message.get("action")

    if action == "STUN_REGISTER":
        peer_id = message.get("peer_id")
        public_ip = message.get("public_ip")
        public_port = message.get("public_port")
        if not _is_positive_int(peer_id):
            return [(_error("Missing or invalid peer_id"), address)]
        if not _is_valid_address(public_ip, public_port):
            return [(_error("Missing or invalid public_ip / public_port"), address)]
        endpoints[peer_id] = {"public": (public_ip, public_port), "contact": address}
        return [({"status": "SUCCESS", "action": "STUN_REGISTER",
                  "public_ip": public_ip, "public_port": public_port}, address)]

    if action == "PUNCH_REQUEST":
        peer_id = message.get("peer_id")
        target_id = message.get("target_peer_id")
        if not _is_positive_int(peer_id) or not _is_positive_int(target_id):
            return [(_error("Missing or invalid peer_id / target_peer_id"), address)]
        if peer_id == target_id:
            return [(_error("A peer cannot punch to itself"), address)]
        if peer_id not in endpoints:
            return [(_error("Register with STUN_REGISTER first"), address)]
        if target_id not in endpoints:
            return [(_error("Target peer is not registered"), address)]

        endpoints[peer_id]["contact"] = address
        requester_public = endpoints[peer_id]["public"]
        target_public = endpoints[target_id]["public"]

        to_requester = {"status": "SUCCESS", "action": "PUNCH_START", "peer_id": target_id,
                        "peer_ip": target_public[0], "peer_port": target_public[1]}
        to_target = {"status": "SUCCESS", "action": "PUNCH_START", "peer_id": peer_id,
                     "peer_ip": requester_public[0], "peer_port": requester_public[1]}
        return [(to_requester, address), (to_target, endpoints[target_id]["contact"])]

    return [(_error("Unknown action"), address)]


class StunServer: #Its wrong, ChatGPT told me that a mistake of my partner and this server
    #is more like a DA server or match some parts of the DA but its definitely not a
    #STUN server.
    """
    A UDP server that runs handle_stun_message on every packet it receives.
    Use port=0 to let the system choose a free port (the chosen one is in .port).
    """

    def __init__(self, host=DEFAULT_HOST, port=DEFAULT_PORT):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, port))
        self.sock.settimeout(0.5)
        self.port = self.sock.getsockname()[1]
        self.endpoints = {}
        self._running = False

    def serve_forever(self):
        self._running = True
        print(f"[*] STUN server running on UDP port {self.port}...")
        while self._running:
            try:
                data, address = self.sock.recvfrom(MAX_PACKET_SIZE)
            except socket.timeout:
                continue
            except OSError:
                # On Windows, sending to a closed port makes the next recvfrom
                # raise ConnectionResetError. It is not a real problem, so ignore.
                continue

            try:
                message = json.loads(data.decode())
            except (UnicodeDecodeError, ValueError):
                self._send(_error("Message is not valid JSON"), address)
                continue

            for response, destination in handle_stun_message(message, address, self.endpoints):
                self._send(response, destination)

        self.sock.close()

    def stop(self):
        self._running = False

    def _send(self, response, destination):
        try:
            self.sock.sendto(json.dumps(response).encode("utf-8"), destination)
        except OSError:
            pass    # the peer is unreachable, nothing to do


if __name__ == "__main__":
    StunServer().serve_forever()