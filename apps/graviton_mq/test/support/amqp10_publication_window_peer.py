"""Independent Proton sender/receiver and a durable external acceptance ledger."""
import hashlib
import os
import socket
import sys

from proton import Described, symbol, ubyte, uint, ulong, ushort
from proton.reactor import AtLeastOnce
from proton.utils import BlockingConnection
from amqp10_resume_peer import (ATTACH, DISPOSITION, FLOW, HEADER, OPEN,
                                begin_session, expect, read, send)
from amqp10_target_peer import transfer


TAGS = [f"order-{index:02}".encode() for index in range(16)]
RETIRED = set(TAGS[10:15])


def body(tag):
    return b"\x00\x53\x75\xa0\x08" + tag


def checksum(tag):
    return hashlib.sha256(tag).hexdigest()


def accepted(sock, remote, tags, first):
    # FLOW replenishes the Session window independently of Link credit.
    pending = dict(enumerate(tags, first))
    while pending:
        _, fields, _ = expect(sock, (FLOW, DISPOSITION), remote)
        if fields[0] is not True:
            continue
        assert fields[0] is True and not fields[3] and fields[4].descriptor == 0x24, fields
        for delivery in range(fields[1], (fields[2] or fields[1]) + 1):
            pending.pop(delivery)


def publish(sock, phase, ledger):
    sock.sendall(HEADER)
    assert read(sock, 8) == HEADER
    send(sock, 0, OPEN, ["window-peer", None, uint(16384), ushort(8)])
    expect(sock, OPEN, 0)
    remote, _ = begin_session(sock, 0)
    handle = uint(2 + phase)
    source = Described(ulong(0x28), [])
    target = Described(ulong(0x29), ["orders", uint(2), symbol("link-detach"), uint(120)])
    offer = None if phase == 1 else dict.fromkeys(list(reversed(TAGS)) + [b"not-shared"])
    send(sock, 0, ATTACH, ["window", handle, False, ubyte(0), ubyte(1), source, target,
                          offer, False, uint(0)])
    _, attach, _ = expect(sock, ATTACH, remote)
    assert attach[2] is True and attach[4] == 1 and attach[6].value == target.value, attach
    tags = TAGS if phase == 1 else [t for t in reversed(TAGS) if phase == 2 or t not in RETIRED]
    if phase > 1:
        assert set(attach[7]) == set(tags) and not attach[8], attach
    _, flow, _ = expect(sock, FLOW, remote)
    assert flow[4] == attach[1] and flow[6] == len(tags), flow
    first = 20 * phase
    for delivery, tag in enumerate(tags, first):
        raw = body(tag)
        if phase == 1:
            partial = tag == TAGS[-1]
            fields = [handle, uint(delivery), tag, uint(0), False, partial]
            transfer(sock, 0, fields, raw[:7] if partial else raw)
        else:
            state = attach[7][tag]
            if phase == 2 and tag == TAGS[-1]:
                assert state.descriptor == 0x23 and state.value == [uint(0), ulong(7)], state
                payload = raw[7:]
            else:
                assert state.descriptor == 0x24, state
                payload = b""
            fields = [handle, uint(delivery), tag, uint(0), False, False, ubyte(1), state, True]
            transfer(sock, 0, fields, payload)

    accepted(sock, remote, tags[:-1] if phase == 1 else tags, first)
    fresh = {1: TAGS[:-1], 2: TAGS[-1:], 3: []}[phase]
    with open(ledger, "a", encoding="ascii") as output:
        for tag in fresh:
            output.write(f"{tag.decode()} {checksum(tag)}\n")
        output.flush()
        os.fsync(output.fileno())
    if phase > 1:
        start, end = (first + 1, first + 5) if phase == 2 else (first, first + len(tags) - 1)
        send(sock, 0, DISPOSITION, [False, uint(start), uint(end), True, Described(ulong(0x24), [])])
    print(f"HELD={phase}", flush=True)
    try:
        while sock.recv(1024):
            pass
    except ConnectionResetError:
        pass


def reconcile(port, ledger):
    with open(ledger, encoding="ascii") as records:
        expected = [line.split() for line in records]
    assert len(expected) == len(TAGS) == len({tag for tag, _ in expected})
    connection = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=8, sasl_enabled=False)
    try:
        receiver = connection.create_receiver("orders", credit=len(expected), options=AtLeastOnce())
        for tag, digest in expected:
            # Proton returns a view into storage owned by Message.
            message = receiver.receive(timeout=5)
            actual = bytes(message.body)
            assert actual == tag.encode() and checksum(actual) == digest, (tag, actual)
            receiver.accept()
        receiver.close()
        print(f"VERIFIED={len(expected)}", flush=True)
    finally:
        connection.close()


if __name__ == "__main__":
    endpoint, step, path = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
    if step == 4:
        reconcile(endpoint, path)
    else:
        with socket.create_connection(("127.0.0.1", endpoint), timeout=15) as client:
            publish(client, step, path)
