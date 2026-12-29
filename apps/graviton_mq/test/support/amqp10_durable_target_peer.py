"""Run one independent Proton sender per broker lifetime."""
import hashlib
import socket
import sys

from proton import Described, symbol, ubyte, uint, ulong, ushort
from amqp10_resume_peer import (ATTACH, DETACH, DISPOSITION, END, FLOW, HEADER, OPEN,
                                begin_session, expect, read, send)
from amqp10_target_peer import transfer


TAG = b"pending"
BODY = b"\x00\x53\x75\xa0\x08abcdefgh"


def check(sock, phase):
    sock.sendall(HEADER)
    assert read(sock, 8) == HEADER
    send(sock, 0, OPEN, ["proton-durable-target", None, uint(16384), ushort(8)])
    expect(sock, OPEN, 0)
    remote, _ = begin_session(sock, 0)
    handle = uint(2)
    source = Described(ulong(0x28), [])
    target = Described(ulong(0x29), ["orders", uint(2), symbol("link-detach"), uint(120)])
    unsettled = None if phase in ("start", "hold") else {TAG: None, b"unknown": None}
    send(sock, 0, ATTACH, ["send-orders", handle, False, ubyte(0), ubyte(1),
                            source, target, unsettled, False, uint(0)])
    _, attach, _ = expect(sock, ATTACH, remote)
    if phase == "timeout":
        _, detach, _ = expect(sock, DETACH, remote)
        assert attach[6] is None and detach[1] and detach[2], (attach, detach)
        return
    assert attach[2] is True and attach[4] == 1 and attach[6].value[:4] == target.value, attach
    if phase == "cleared":
        assert attach[7] == {}, attach
        return  # Full queue, no new credit.
    _, flow, _ = expect(sock, FLOW, remote)
    assert flow[4] == attach[1] and flow[6] == 1, flow
    if phase == "start":
        transfer(sock, 0, [handle, uint(3), TAG, uint(0), False, True], BODY[:7])
        expect(sock, FLOW, remote)
        send(sock, 0, END, [])
        expect(sock, END, remote)
        return

    if phase == "hold":
        transfer(sock, 0, [handle, uint(3), TAG, uint(0), False, False], BODY)
        expect(sock, FLOW, remote)
        _, disp, _ = expect(sock, DISPOSITION, remote)
        assert disp[0] and disp[1] == 3 and not disp[3] and disp[4].descriptor == 0x24, disp
        print(f"ACCEPTED={TAG.decode()} {hashlib.sha256(BODY).hexdigest()}", flush=True)
        try:
            assert sock.recv(1) == b""
        except ConnectionResetError:
            pass
        return

    assert list(attach[7]) == [TAG], attach
    state = attach[7][TAG]
    if phase == "publish":
        assert state.descriptor == 0x23 and state.value == [uint(0), ulong(7)], state
        body = BODY[7:]
    else:
        assert state.descriptor == 0x24, state
        body = b""

    transfer(sock, 0, [handle, uint(9), TAG, uint(0), False, False, ubyte(1), state, True], body)
    expect(sock, FLOW, remote)
    _, disp, _ = expect(sock, DISPOSITION, remote)
    assert disp[0] and disp[1] == 9 and not disp[3] and disp[4].descriptor == 0x24, disp
    if phase == "confirm":
        send(sock, 0, DISPOSITION, [False, uint(9), None, True, disp[4]])
        send(sock, 0, END, [])
        expect(sock, END, remote)
    # Otherwise abandon TCP before returning the sender settlement.


if __name__ == "__main__":
    with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=8) as connection:
        check(connection, sys.argv[2])
