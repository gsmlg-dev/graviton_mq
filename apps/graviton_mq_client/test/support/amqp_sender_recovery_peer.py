"""Proton 0.40.0 receiver codec peer. Resume a fragmented delivery on a new channel."""

import socket
import struct

import proton
from proton import Data, Described, Message, symbol, ubyte, uint, ulong, ushort

HEADER = b"AMQP\x00\x01\x00\x00"
OPEN, BEGIN, ATTACH, FLOW, TRANSFER, DISPOSITION = range(0x10, 0x16)
CLOSE = 0x18
TAG = b"tag-one"


def read(sock, size):
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        assert chunk, "unexpected EOF"
        buf.extend(chunk)
    return bytes(buf)


def expect(sock, channel, code, trailing_flows=0):
    size, offset, kind, remote = struct.unpack("!IBBH", read(sock, 8))
    assert 8 <= 4 * offset < size <= 512 and kind == 0 and remote == channel
    frame = read(sock, size - 8)[4 * offset - 8:]
    data = Data()
    # Proton 0.40.0 returns unhashable writable views for binary keys by default.
    data.get_mappings = {**Data.get_mappings, Data.BINARY: lambda item: bytes(item.get_binary())}
    consumed = data.decode(frame)
    data.rewind()
    assert data.next() == Data.DESCRIBED
    pdu = data.get_object()
    # Session window replenishment may precede the Close.
    if trailing_flows and pdu.descriptor == FLOW:
        assert len(pdu.value) < 5 or pdu.value[4] is None
        return expect(sock, channel, code, trailing_flows - 1)
    assert pdu.descriptor == code, (code, pdu)
    return pdu.value + [None] * 12, frame[consumed:]


def send(sock, channel, code, fields):
    data = Data()
    data.put_object(Described(ulong(code), fields))
    body = data.encode()
    sock.sendall(struct.pack("!IBBH", 8 + len(body), 2, 0, channel) + body)


def receive(sock, prefix):
    sock.settimeout(8)
    resuming = prefix is not None
    channel = 2 if resuming else 1
    handle = uint(3 if resuming else 1)
    assert read(sock, 8) == HEADER
    expect(sock, 0, OPEN)
    sock.sendall(HEADER)
    send(sock, 0, OPEN, ["proton-target", None, uint(512), ushort(4)])
    begin, _ = expect(sock, 0, BEGIN)
    # The first socket must deliver exactly one fragment. Keep its unused credit.
    window = uint(16 if resuming else 1)
    send(sock, channel, BEGIN, [ushort(0), uint(0), window, uint(16)])
    attach, _ = expect(sock, 0, ATTACH)
    assert attach[0] == "resume" and attach[2] is False
    assert attach[6].descriptor == 0x29 and attach[6].value[0] == "q"
    assert attach[6].value[2:4] == [symbol("link-detach"), 30]
    assert attach[7] == ({TAG: None} if resuming else None) and not attach[8]
    position = Described(ulong(0x23), [uint(0), ulong(6)])
    unsettled = {TAG: position} if resuming else None
    source = Described(ulong(0x28), [])
    send(sock, channel, ATTACH, ["resume", handle, True, ubyte(0), ubyte(0),
                                 source, attach[6], unsettled])
    flow = [begin[1], window, uint(0), uint(16)]
    send(sock, channel, FLOW, flow + [None, None, None, None, False, True])
    echo, _ = expect(sock, 0, FLOW)
    assert echo[2] == begin[1] and echo[4] is None
    send(sock, channel, FLOW, flow + [handle, attach[9], uint(1 if resuming else 2)])
    transfer, data = expect(sock, 0, TRANSFER)
    assert transfer[0] == attach[1] and transfer[2] == TAG
    assert bool(transfer[8]) == resuming and not transfer[4] and not transfer[9]
    assert transfer[5] and len(data) > 6
    if not resuming:
        return data[:6]

    assert transfer[7] == position, transfer
    delivery_id = transfer[1]
    raw = prefix + data
    while transfer[5]:
        transfer, data = expect(sock, 0, TRANSFER)
        assert transfer[0] == attach[1] and not transfer[9]
        raw += data
    message = Message()
    message.decode(raw)
    assert bytes(message.body) == b"0123456789" * 128
    outcome = Described(ulong(0x24), [])
    send(sock, channel, DISPOSITION, [True, delivery_id, None, True, outcome])
    expect(sock, 0, CLOSE, trailing_flows=16)
    send(sock, 0, CLOSE, [])
    print("resumed fragment matched", flush=True)


assert proton.VERSION == (0, 40, 0)
with socket.socket() as listener:
    listener.settimeout(10)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    print("ready", listener.getsockname()[1], flush=True)
    with listener.accept()[0] as first:
        saved = receive(first, None)
    with listener.accept()[0] as second:
        receive(second, saved)
