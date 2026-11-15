"""
"Communication with Google STUN server" component.

A STUN server tells a computer which public address (ip + port) its router
created for a UDP socket. The peer sends a "binding request" FROM THE SAME
UDP socket it will later use for hole punching, so the answer is the address
other peers have to use.

"""

import os
import socket
import struct
import time

GOOGLE_STUN_SERVERS = [
    ("stun.l.google.com", 19302),
    ("stun1.l.google.com", 19302),
    ("stun2.l.google.com", 19302),
]

MAGIC_COOKIE = 0x2112A442
BINDING_REQUEST = 0x0001
BINDING_SUCCESS = 0x0101
ATTR_MAPPED_ADDRESS = 0x0001
ATTR_XOR_MAPPED_ADDRESS = 0x0020
FAMILY_IPV4 = 0x01


def build_binding_request():
    """Returns (packet bytes, transaction id)."""
    transaction_id = os.urandom(12)
    header = struct.pack("!HHI", BINDING_REQUEST, 0, MAGIC_COOKIE) + transaction_id
    return header, transaction_id


def parse_binding_response(data, transaction_id):
    """
    Returns the (ip, port) written in a binding response, or None if the packet
    is not a valid answer to the request with this transaction id.
    """
    if len(data) < 20:
        return None
    message_type, message_length, cookie = struct.unpack("!HHI", data[:8])
    if message_type != BINDING_SUCCESS or cookie != MAGIC_COOKIE:
        return None
    if data[8:20] != transaction_id or len(data) < 20 + message_length:
        return None

    attributes = data[20:20 + message_length]
    mapped = None
    offset = 0
    while offset + 4 <= len(attributes):
        attr_type, attr_length = struct.unpack("!HH", attributes[offset:offset + 4])
        value = attributes[offset + 4:offset + 4 + attr_length]
        if len(value) < attr_length:
            break

        if attr_type == ATTR_XOR_MAPPED_ADDRESS and attr_length >= 8 and value[1] == FAMILY_IPV4:
            port = struct.unpack("!H", value[2:4])[0] ^ (MAGIC_COOKIE >> 16)
            ip_number = struct.unpack("!I", value[4:8])[0] ^ MAGIC_COOKIE
            return socket.inet_ntoa(struct.pack("!I", ip_number)), port
        if attr_type == ATTR_MAPPED_ADDRESS and attr_length >= 8 and value[1] == FAMILY_IPV4:
            mapped = (socket.inet_ntoa(value[4:8]), struct.unpack("!H", value[2:4])[0])

        offset += 4 + attr_length + (-attr_length % 4)    # attributes are padded to 4 bytes
    return mapped


def discover_public_address(sock, stun_servers=None, timeout=2.0, attempts=2):
    """
    Asks the STUN servers (Google's by default) for the public address of 'sock'.
    Returns (ip, port), or None if no server answered.

    Packets on this socket that are not the STUN answer are dropped while
    waiting, so call this before the socket is used for anything else.
    """
    for host, port in (stun_servers or GOOGLE_STUN_SERVERS):
        try:
            server_address = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
        except OSError:
            continue        # the name could not be resolved, try the next server

        for _ in range(attempts):
            packet, transaction_id = build_binding_request()
            try:
                sock.sendto(packet, server_address)
            except OSError:
                break
            deadline = time.monotonic() + timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                sock.settimeout(remaining)
                try:
                    data, sender = sock.recvfrom(2048)
                except socket.timeout:
                    break
                except OSError:
                    continue    # Windows: ConnectionResetError after a closed port
                if sender != server_address:
                    continue
                result = parse_binding_response(data, transaction_id)
                if result:
                    return result
    return None