"""Independent TLS 1.3 and WebSocket peer for the Proton Target recovery check."""
import base64
import hashlib
import http.client
import os
import socket
import ssl
import struct
import sys

from proton import VERSION, Data, Described, symbol, ulong
from amqp10_resume_peer import HEADER, read
from amqp10_target_peer import check


def upgrade(sock, port, protocol):
    key = base64.b64encode(os.urandom(16))
    sock.sendall((f"GET /amqp HTTP/1.1\r\nHost: localhost:{port}\r\n"
                  "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                  "Sec-WebSocket-Version: 13\r\n"
                  f"Sec-WebSocket-Key: {key.decode()}\r\n"
                  f"Sec-WebSocket-Protocol: {protocol}\r\n\r\n").encode())
    with http.client.HTTPResponse(sock) as response:
        response.begin()
        if protocol != "amqp":
            assert response.status == 400, response.status
            return
        assert response.status == 101, response.status
        assert response.getheader("Sec-WebSocket-Protocol") == "amqp"
        guid = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        expected = base64.b64encode(hashlib.sha1(key + guid).digest()).decode()
        assert response.getheader("Sec-WebSocket-Accept") == expected


class BinaryStream:
    """Adapt short masked requests and unmasked binary replies to the codec peer."""

    def __init__(self, sock):
        self.sock = sock
        self.buffer = b""

    def sendall(self, data):
        mask = os.urandom(4)
        masked = bytes(value ^ mask[i % 4] for i, value in enumerate(data))
        length = len(data)
        size = bytes([128 + length]) if length < 126 else struct.pack("!BH", 254, length)
        self.sock.sendall(b"\x82" + size + mask + masked)

    def message(self):
        opcode, length = read(self.sock, 2)
        assert opcode == 0x82 and length <= 126, (opcode, length)
        if length == 126:
            length = struct.unpack("!H", read(self.sock, 2))[0]
        return read(self.sock, length)

    def recv(self, count):
        if not self.buffer:
            self.buffer = self.message()
            if self.buffer.startswith(b"AMQP"):
                assert self.buffer == HEADER
        data, self.buffer = self.buffer[:count], self.buffer[count:]
        return data


def sasl_fields(ws, code):
    frame = ws.message()
    size, offset, kind, channel = struct.unpack("!IBBH", frame[:8])
    assert (size, offset, kind, channel) == (len(frame), 2, 1, 0)
    data = Data()
    assert data.decode(frame[8:]) == size - 8
    data.rewind()
    assert data.next() == Data.DESCRIBED
    pdu = data.get_object()
    assert pdu.descriptor == code, pdu
    return pdu.value


def sasl(ws):
    header = b"AMQP\x03\x01\x00\x00"
    ws.sendall(header)
    assert ws.message() == header
    mechanisms, = sasl_fields(ws, 0x40)
    if isinstance(mechanisms, symbol):
        mechanisms = [mechanisms]
    assert list(mechanisms) == [symbol("ANONYMOUS")], mechanisms
    data = Data()
    data.put_object(Described(ulong(0x41), [symbol("ANONYMOUS")]))
    init = data.encode()
    ws.sendall(struct.pack("!IBBH", 8 + len(init), 2, 1, 0) + init)
    assert sasl_fields(ws, 0x44)[0] == 0


if __name__ == "__main__":
    assert VERSION == (0, 40, 0), VERSION
    port = int(sys.argv[1])
    context = ssl.create_default_context(cafile=sys.argv[2])
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.set_alpn_protocols(["http/1.1"])
    for protocol in ("mqtt", "amqp"):
        with socket.create_connection(("127.0.0.1", port), timeout=5) as tcp:
            with context.wrap_socket(tcp, server_hostname="localhost") as sock:
                assert sock.version() == "TLSv1.3"
                assert sock.selected_alpn_protocol() == "http/1.1"
                upgrade(sock, port, protocol)
                if protocol == "amqp":
                    ws = BinaryStream(sock)
                    sasl(ws)
                    check(ws)
