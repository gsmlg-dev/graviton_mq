"""Independent AMQP 1.0 receiver that resumes one delivery after a TCP drop."""

import socket
import struct
import sys

import proton
from proton import Data, Delivery, Described, Message, symbol, ubyte, uint, ulong, ushort
from proton.reactor import AtLeastOnce
from proton.utils import BlockingConnection

HEADER = b"AMQP\x00\x01\x00\x00"
OPEN, BEGIN, ATTACH, FLOW, TRANSFER, DISPOSITION, DETACH, END, CLOSE = range(0x10, 0x19)
LINK = "recoverable-orders"


def publish(port):
    connection = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=5, sasl_enabled=False)
    try:
        sender = connection.create_sender("orders", options=AtLeastOnce())
        delivery = sender.send(Message(body="recover-me"), timeout=5)
        assert delivery.remote_state == Delivery.ACCEPTED, delivery.remote_state
    finally:
        connection.close()


# Use Proton's AMQP value codec directly so the receiver controls the exact
# unsettled map on the wire, independent of Proton's high-level link state.
def send(sock, channel, code, fields):
    data = Data()
    data.put_object(Described(ulong(code), fields))
    body = data.encode()
    sock.sendall(struct.pack("!IBBH", 8 + len(body), 2, 0, channel) + body)


def read(sock, size):
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        assert chunk, "unexpected EOF"
        buf.extend(chunk)
    return bytes(buf)


def expect(sock, code, channel=None):
    size, offset, kind, remote = struct.unpack("!IBBH", read(sock, 8))
    assert 8 <= 4 * offset < size <= 16384 and kind == 0
    assert channel is None or channel == remote, (channel, remote)
    frame = read(sock, size - 8)[4 * offset - 8:]
    data = Data()
    # Proton 0.40 returns writable views, unusable as unsettled map keys.
    data.get_mappings = {**Data.get_mappings, Data.BINARY: lambda d: bytes(d.get_binary())}
    consumed = data.decode(frame)
    data.rewind()
    assert data.next() == Data.DESCRIBED
    pdu = data.get_object()
    assert pdu.descriptor in (code if isinstance(code, tuple) else (code,)), (code, pdu)
    return remote, pdu.value, frame[consumed:]


def begin_session(sock, channel):
    send(sock, channel, BEGIN, [None, uint(0), uint(100), uint(100), uint(8)])
    remote, begin, _ = expect(sock, BEGIN)
    assert begin[0] == channel, begin
    return remote, begin


def detach_link(sock, channel, remote, handle, remote_handle):
    send(sock, channel, DETACH, [handle, True])
    _, detach, _ = expect(sock, DETACH, remote)
    assert detach[0] == remote_handle and detach[1] and not any(detach[2:]), detach


def close_connection(sock):
    send(sock, 0, CLOSE, [])
    _, close, _ = expect(sock, CLOSE, 0)
    assert not any(close), close


def receive(sock, mode, tag, original=None):
    resuming = tag is not None
    # Use a new channel and local handle. Only the container and link name persist.
    channel = 1 if resuming else 0
    handle = uint(3 if resuming else 1)
    if mode not in ("replace", "offset") or not resuming:
        sock.sendall(HEADER)
        assert read(sock, 8) == HEADER
        send(sock, 0, OPEN, ["proton-resume", None, uint(16384), ushort(8)])
        expect(sock, OPEN, 0)
    remote, begin = begin_session(sock, channel)
    source = Described(ulong(0x28), ["orders", uint(0), symbol("link-detach"), uint(30)])
    target = Described(ulong(0x29), [])
    # A three-byte prefix ends immediately after the first descriptor.
    position = Described(ulong(0x23), [uint(0), ulong(3)]) if mode == "offset" and resuming else None
    unsettled = {tag: position} if resuming else None
    send(sock, channel, ATTACH, [LINK, handle, True, ubyte(0), ubyte(0), source, target, unsettled])
    _, attach, _ = expect(sock, ATTACH, remote)
    assert attach[0] == LINK and attach[2] is False, attach
    assert attach[3] == 0 and attach[4] in (None, 0), attach
    assert attach[5] and attach[5].descriptor == 0x28, attach
    address, durable, expiry, timeout = attach[5].value[:4]
    assert address == "orders" and durable in (None, 0), attach
    assert expiry == symbol("link-detach") and timeout == 30, attach
    assert attach[7] == ({tag: None} if resuming else None) and not attach[8], attach

    # Leave one unused credit on the old link. A session-only echo checks
    # the new session has emitted no Transfer before we grant fresh credit.
    window = [begin[1], uint(100), uint(0), uint(100)]
    send(sock, channel, FLOW, window + [None, None, None, None, False, True])
    _, echo, _ = expect(sock, FLOW, remote)
    assert echo[2] == begin[1] and (len(echo) < 5 or echo[4] is None), echo
    send(sock, channel, FLOW, window + [handle, attach[9], uint(1 if resuming else 2)])
    _, transfer, payload = expect(sock, TRANSFER, remote)
    fields = transfer + [None] * 11
    assert fields[0] == attach[1] and isinstance(fields[1], uint), transfer
    assert isinstance(fields[2], bytes) and fields[2], transfer
    assert not fields[4] and not fields[5] and not fields[9], transfer
    assert bool(fields[8]) == resuming, transfer
    if position is not None:
        assert fields[7] == position, transfer
        assert len(original) > 3 and payload == original[3:], (payload, original)
        payload = original[:3] + payload
    message = Message()
    message.decode(payload)
    assert message.body == "recover-me", message.body
    # The broker replenishes its outgoing session window after writing.
    _, updated, _ = expect(sock, FLOW, remote)
    assert updated[2] == begin[1] + 1, updated
    if not resuming:
        if mode == "drop":
            # Drop TCP without Disposition, Detach, End or Close.
            print(fields[2].hex(), flush=True)
            return
        if mode == "detach":
            detach_link(sock, channel, remote, handle, attach[1])
        else:
            assert mode in ("end", "replace", "offset")
            send(sock, channel, END, [])
            _, end, _ = expect(sock, END, remote)
            assert not any(end), end
            if mode in ("replace", "offset"):
                # Begin a new Session without another protocol header or Open.
                return receive(sock, mode, fields[2], payload)
        # An ambiguous outcome must not tear down the whole connection.
        begin_session(sock, 2)
        close_connection(sock)
        print(fields[2].hex(), flush=True)
        return

    assert fields[2] == tag, transfer
    send(sock, channel, DISPOSITION, [True, fields[1], None, True, Described(ulong(0x24), [])])
    detach_link(sock, channel, remote, handle, attach[1])
    close_connection(sock)
    print("PASS resumed=1 accepted=1" + (" offset=3" if position else ""), flush=True)


if __name__ == "__main__":
    assert proton.VERSION == (0, 40, 0), proton.VERSION
    port = int(sys.argv[1])
    mode = sys.argv[2]
    tag = bytes.fromhex(sys.argv[3]) if mode == "resume" else None
    if tag is None:
        publish(port)
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        receive(sock, mode, tag)
