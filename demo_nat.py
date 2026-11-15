import socket
import struct
import threading
import time

from google_stun import (ATTR_XOR_MAPPED_ADDRESS, BINDING_REQUEST, BINDING_SUCCESS,
                         FAMILY_IPV4, MAGIC_COOKIE)
from hole_punch_client import HolePunchClient
from stun_server import StunServer


class SimulatedRouterSocket:
    """
    A real UDP socket behind a simulated router:
      sending a packet to an address opens a "hole" for that exact address
      a packet from an address with no hole is dropped silently
    """

    def __init__(self):
        self.inner = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.holes = set()          # addresses we sent to
        self.dropped = []           # senders of the packets the router dropped
        self._timeout = None

    def bind(self, address):
        self.inner.bind(address)

    def getsockname(self):
        return self.inner.getsockname()

    def settimeout(self, timeout):
        self._timeout = timeout
        self.inner.settimeout(timeout)

    def sendto(self, data, address):
        self.holes.add(address)
        return self.inner.sendto(data, address)

    def recvfrom(self, size):
        deadline = None if self._timeout is None else time.monotonic() + self._timeout
        while True:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise socket.timeout("timed out")
                self.inner.settimeout(remaining)
            data, sender = self.inner.recvfrom(size)
            if sender in self.holes:
                return data, sender
            self.dropped.append(sender)     # no hole for this sender, the router drops it

    def close(self):
        self.inner.close()


def stun_response(request, sender):
    """The answer of a STUN server: tells the sender the address it came from."""
    if len(request) != 20 or struct.unpack("!HHI", request[:8]) != (BINDING_REQUEST, 0, MAGIC_COOKIE):
        return None
    ip, port = sender
    value = struct.pack("!BBH", 0, FAMILY_IPV4, port ^ (MAGIC_COOKIE >> 16))
    value += struct.pack("!I", struct.unpack("!I", socket.inet_aton(ip))[0] ^ MAGIC_COOKIE)
    attribute = struct.pack("!HH", ATTR_XOR_MAPPED_ADDRESS, len(value)) + value
    return struct.pack("!HHI", BINDING_SUCCESS, len(attribute), MAGIC_COOKIE) + request[8:20] + attribute


def start_local_stun():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))

    def loop():
        while True:
            try:
                data, sender = sock.recvfrom(2048)
            except OSError:
                continue        # Windows: ConnectionResetError after a closed port
            response = stun_response(data, sender)
            if response:
                sock.sendto(response, sender)

    threading.Thread(target=loop, daemon=True).start()
    return sock.getsockname()


def make_peer(peer_id, da_address, stun_address):
    """A peer behind its own simulated router, registered at the DA."""
    router = SimulatedRouterSocket()
    router.bind(("127.0.0.1", 0))
    client = HolePunchClient(peer_id, da_address)
    client.sock.close()         # the client made its own socket, use the router socket instead
    client.sock = router
    if client.register(stun_servers=[stun_address]) is None:
        raise SystemExit(f"Peer {peer_id} could not register: {client.last_error}")
    print(f"  peer {peer_id} registered, public address {client.public_address[0]}:{client.public_address[1]}")
    return client, router


stun_address = start_local_stun()
da = StunServer(host="127.0.0.1", port=0)
threading.Thread(target=da.serve_forever, daemon=True).start()
da_address = ("127.0.0.1", da.port)

ok = True

print("\n=== Part 1: peer 1 sends directly to peer 2, without hole punching ===")
peer1, router1 = make_peer(1, da_address, stun_address)
peer2, router2 = make_peer(2, da_address, stun_address)

peer1.send_data(peer2.public_address, b"hello")
print("  peer 1 sent a packet to peer 2")
data, sender = peer2.receive_data(timeout=1.5)
if data is None:
    print(f"  peer 2 received nothing. The router of peer 2 dropped {len(router2.dropped)} packet(s):")
    print("  peer 2 never sent anything to peer 1, so there is no hole for it.")
else:
    ok = False
    print("  UNEXPECTED: the packet arrived")

print("\n=== Part 2: peer 3 and peer 4 use hole punching ===")
peer3, router3 = make_peer(3, da_address, stun_address)
peer4, router4 = make_peer(4, da_address, stun_address)

result = {}
waiter = threading.Thread(target=lambda: result.update(p4=peer4.wait_for_punch(timeout=8)))
waiter.start()
print("  peer 3 asks the DA to connect it to peer 4...")
p3_result = peer3.request_punch(4, timeout=8)
waiter.join()

if p3_result and result.get("p4"):
    print(f"  peer 3 is connected to {p3_result[0]}:{p3_result[1]}")
    print(f"  peer 4 is connected to {result['p4'][0]}:{result['p4'][1]}")
    peer3.send_data(p3_result, b"hello from peer 3")
    data, _ = peer4.receive_data(timeout=3)
    print("  peer 4 received:", data.decode() if data else "nothing")
    peer4.send_data(result["p4"], b"hello from peer 4")
    data2, _ = peer3.receive_data(timeout=3)
    print("  peer 3 received:", data2.decode() if data2 else "nothing")
    ok = ok and data == b"hello from peer 3" and data2 == b"hello from peer 4"
else:
    ok = False
    print("  hole punching failed:", peer3.last_error, "/", peer4.last_error)

print("\nThe demo worked as expected." if ok else "\nThe demo did NOT work as expected.")
for c in (peer1, peer2, peer3, peer4):
    c.close()
da.stop()
raise SystemExit(0 if ok else 1)