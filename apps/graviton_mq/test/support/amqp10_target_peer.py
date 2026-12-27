"""Use Proton's codec on both sides of a suspended publishing link."""
import socket
import struct
import sys

from proton import Data, Described, symbol, ubyte, uint, ulong, ushort
from amqp10_resume_peer import (ATTACH, DISPOSITION, END, FLOW, HEADER, OPEN, TRANSFER,
                                begin_session, close_connection, detach_link, expect, read, send)


def transfer(sock, channel, fields, body):
    data = Data()
    data.put_object(Described(ulong(TRANSFER), fields))
    encoded = data.encode() + body
    sock.sendall(struct.pack("!IBBH", len(encoded) + 8, 2, 0, channel) + encoded)


def publisher(sock, channel, unsettled):
    remote, _ = begin_session(sock, channel)
    handle = uint(channel + 2)
    source = Described(ulong(0x28), [])
    target = Described(ulong(0x29), ["orders", uint(0), symbol("link-detach"), uint(20)])
    send(sock, channel, ATTACH, ["send-orders", handle, False, ubyte(0), ubyte(0),
                                 source, target, unsettled, False, uint(0)])
    _, attach, _ = expect(sock, ATTACH, remote)
    assert attach[2] is True and attach[6].value[2:4] == target.value[2:4], attach
    _, flow, _ = expect(sock, FLOW, remote)
    assert flow[4] == attach[1] and flow[6] == 1, flow
    return remote, handle, attach


def check(sock):
    sock.sendall(HEADER)
    assert read(sock, 8) == HEADER
    send(sock, 0, OPEN, ["proton-target", None, uint(16384), ushort(8)])
    expect(sock, OPEN, 0)

    tag = b"pending"
    body = b"\x00\x53\x75\xa0\x08abcdefgh"
    remote, handle, _ = publisher(sock, 0, None)
    transfer(sock, 0, [handle, uint(3), tag, uint(0), False, True], body[:7])
    expect(sock, FLOW, remote)
    send(sock, 0, END, [])
    expect(sock, END, remote)

    remote, handle, attach = publisher(sock, 1, {tag: None, b"missing": None})
    assert list(attach[7]) == [tag], attach
    pos = attach[7][tag]
    assert pos.descriptor == 0x23 and pos.value == [uint(0), ulong(7)], pos
    transfer(sock, 1, [handle, uint(9), tag, uint(0), False, False, None, pos, True], body[7:])
    expect(sock, FLOW, remote)
    _, disp, _ = expect(sock, DISPOSITION, remote)
    assert disp[0] and disp[1] == 9 and disp[3] and disp[4].descriptor == 0x24, disp
    expect(sock, FLOW, remote)
    send(sock, 1, END, [])
    expect(sock, END, remote)

    # The first settlement mode retired the delivery. Never infer a
    # second acceptance or offer the partial prefix again.
    remote, handle, attach = publisher(sock, 2, {tag: None})
    assert attach[7] == {}, attach
    detach_link(sock, 2, remote, handle, attach[1])
    close_connection(sock)
    print("PASS target offset=7 accepted=1")


if __name__ == "__main__":
    with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=8) as connection:
        check(connection)
