#STUN server written by us, we dont have any free internet provider
#for make him act like a real STUN server, saved for future
import socket
import struct

"""
CONSTANTS:
"""
MAGIC_COOKIE = 0x2112A442 #Magic Coockie is a identifier for STUN protocol message, required for any STUN request/response.

BINDING_REQUEST = 0x0001
BINDING_SUCCESS_RESPONSE = 0x0101

XOR_MAPPED_ADDRESS = 0x0020

STUN_HEADER_SIZE = 20
BUFFER_SIZE = 2048

HOST = "0.0.0.0"
PORT = 3478

def parse_stun_request (data):
    """
    Validate a basic STUN Binding Request.
    Return the transaction ID if vaild.
    """

    if len(data) < STUN_HEADER_SIZE:
        return None #Validating the request is in the correct size, if not theres data overload or lack of data for responsing STUN request.

    message_type, message_length, magic_cookie = struct.unpack(
        "!HHI", data[:8]
    ) #Unpacks the first 8 bytes of the STUN request and devides the data into variables (Which is the request headers).

    transaction_id = data[8:20] #Extracting the transaction ID from the request, required for request/response identification.

    if message_type != BINDING_REQUEST:
        return None #Validating the request is a Binding Request, if not the STUN server have nothing to do with this request.

    if magic_cookie != MAGIC_COOKIE:
        return None #Validating the request have the STUN protocol identifier we defined.

    if message_length % 4 != 0:
        return None #Validating the request attributes is multiple of 4, if not the request didn't conform to the expected structure of STUN request.

    if len(data) != STUN_HEADER_SIZE + message_length:
        return None #Validating the received request length matches the length which typed in the request header, if not the request dosen't match the requester declared length.
    
    return transaction_id


def build_xor_mapped_address(client_address):
    """
    Build an IPv4 XOR-MAPPED-ADDRESS attribute.
    """

    client_ip, client_port = client_address

    ip_bytes = socket.inet_aton(client_ip)

    # XOR the port with the first 16 bits of the magic cookie
    xor_port = client_port ^ (MAGIC_COOKIE >> 16)

    # XOR the IPv4 address with the magic cookie
    cookie_bytes = struct.pack("!I", MAGIC_COOKIE)

    xor_ip = bytes(
        ip_bytes[i] ^ cookie_bytes[i]
        for i in range(4)
    )

    # Reserved + IPv4 family + XOR port + XOR address
    attribute_value = (
        struct.pack("!BBH", 0, 0x01, xor_port)
        + xor_ip
    )

    # Attribute type + attribute length + value
    attribute = struct.pack(
        "!HH",
        XOR_MAPPED_ADDRESS,
        len(attribute_value)
    ) + attribute_value

    return attribute


def build_stun_response(transaction_id, client_address):
    """
    Build a Binding Success Response.
    """

    mapped_address = build_xor_mapped_address(client_address)

    message_length = len(mapped_address)

    header = struct.pack(
        "!HHI12s",
        BINDING_SUCCESS_RESPONSE,
        message_length,
        MAGIC_COOKIE,
        transaction_id
    )

    return header + mapped_address


def serve_forever():
    """
    Start the UDP STUN server.
    """

    server_socket = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    server_socket.bind((HOST, PORT))

    print(f"STUN server listening on {HOST}:{PORT}")

    try:
        while True:

            data, client_address = server_socket.recvfrom(
                BUFFER_SIZE
            )

            transaction_id = parse_stun_request(data)

            if transaction_id is None:
                print(f"Invalid request from {client_address}")
                continue

            response = build_stun_response(
                transaction_id,
                client_address
            )

            server_socket.sendto(
                response,
                client_address
            )

            print(
                f"STUN request from "
                f"{client_address[0]}:{client_address[1]}"
            )

    except KeyboardInterrupt:
        print("\nSTUN server stopped.")

    finally:
        server_socket.close()


if __name__ == "__main__":
    serve_forever()


    

