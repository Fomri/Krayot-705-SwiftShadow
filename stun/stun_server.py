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
    



    

