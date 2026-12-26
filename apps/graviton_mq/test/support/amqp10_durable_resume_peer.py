"""Proton receiver that keeps three live unsettled deliveries across broker death."""
import socket
import sys

import proton
from proton import Delivery, Described, Message, symbol, ubyte, uint, ulong, ushort
from proton.reactor import AtLeastOnce
from proton.utils import BlockingConnection

from amqp10_resume_peer import (
    ATTACH, DISPOSITION, FLOW, HEADER, OPEN, TRANSFER,
    begin_session, close_connection, detach_link, expect, read, send,
)

LINK = "durable-orders"
BODIES = ("order-1", "order-2", "order-3")


def publish(port):
    connection = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=5, sasl_enabled=False)
    try:
        sender = connection.create_sender("orders", options=AtLeastOnce())
        for body in BODIES:
            delivery = sender.send(Message(body=body, durable=True), timeout=5)
            assert delivery.remote_state == Delivery.ACCEPTED, delivery.remote_state
    finally:
        connection.close()


def receive(sock, generation, saved, retired):
    resuming = generation > 0
    channel, handle = generation, uint(1 + generation)
    sock.sendall(HEADER)
    assert read(sock, 8) == HEADER
    send(sock, 0, OPEN, ["durable-proton", None, uint(16384), ushort(8)])
    _, opened, _ = expect(sock, OPEN, 0)
    assert opened[0] == "durable-resume-broker", opened
    remote, begin = begin_session(sock, channel)
    source = Described(ulong(0x28), ["orders", uint(2), symbol("link-detach"), uint(120)])
    target = Described(ulong(0x29), [])
    # A map has no ordering contract. The broker must match each tag to its own body.
    # Re-offer the original map after both crashes. The last Attach must
    # exclude the retired delivery even when this peer still lists it.
    unsettled = dict.fromkeys(reversed(saved)) if resuming else None
    expected = {tag: body for tag, body in saved.items() if tag != retired}
    send(sock, channel, ATTACH, [LINK, handle, True, ubyte(0), ubyte(0), source, target, unsettled])
    _, attach, _ = expect(sock, ATTACH, remote)
    assert attach[0] == LINK and attach[2] is False, attach
    assert attach[5] and attach[5].descriptor == 0x28, attach
    assert attach[5].value[:4] == source.value, attach
    assert isinstance(attach[5].value[1], uint), attach
    overlap = dict.fromkeys(expected) if resuming else None
    assert attach[7] == overlap and not attach[8], attach

    # A session echo must precede any Transfer until this receiver grants credit.
    window = [begin[1], uint(100), uint(0), uint(100)]
    send(sock, channel, FLOW, window + [None, None, None, None, False, True])
    _, echo, _ = expect(sock, FLOW, remote)
    assert echo[2] == begin[1] and (len(echo) < 5 or echo[4] is None), echo
    bodies, ids = {}, {}
    count = len(expected) if resuming else len(BODIES)
    for i in range(count):
        window[0] = uint(begin[1] + i)
        send(sock, channel, FLOW, window + [handle, uint(attach[9] + i), uint(1)])
        _, transfer, payload = expect(sock, TRANSFER, remote)
        fields = transfer + [None] * 11
        assert fields[0] == attach[1] and isinstance(fields[1], uint), transfer
        assert fields[1] not in ids.values() and isinstance(fields[2], bytes) and fields[2], transfer
        assert fields[2] not in bodies and bool(fields[8]) == resuming, transfer
        assert not fields[4] and not fields[5] and not fields[9], transfer
        message = Message()
        message.decode(payload)
        assert message.durable, message.body
        bodies[fields[2]] = message.body
        ids[fields[2]] = fields[1]
        _, updated, _ = expect(sock, FLOW, remote)
        assert updated[2] == begin[1] + i + 1, updated

    def accept(tag):
        send(sock, channel, DISPOSITION, [True, ids[tag], None, True, Described(ulong(0x24), [])])

    if generation == 0:
        assert sorted(bodies.values()) == list(BODIES), bodies
        print("HELD=3", flush=True)
    else:
        assert bodies == expected, (bodies, expected)
        if generation == 1:
            retired = next(tag for tag in bodies if bodies[tag] == "order-2")
            accept(retired)
            print("ACCEPTED=1", flush=True)
        else:
            for tag in reversed(bodies):
                accept(tag)
            print("ACCEPTED=2", flush=True)
            assert sys.stdin.readline().strip() == "close"
            detach_link(sock, channel, remote, handle, attach[1])
            close_connection(sock)
            return

    # No Detach or TCP close before SIGKILL. A resumed delivery has to come
    # from the persisted claim without any graceful disconnect checkpoint.
    assert sock.recv(1) == b""
    return bodies, retired


if __name__ == "__main__":
    assert proton.VERSION == (0, 40, 0), proton.VERSION
    port = int(sys.argv[1])
    publish(port)
    with socket.create_connection(("127.0.0.1", port), timeout=15) as first:
        saved, _ = receive(first, 0, {}, None)
    with socket.create_connection(("127.0.0.1", int(sys.stdin.readline())), timeout=15) as second:
        _, retired = receive(second, 1, saved, None)
    with socket.create_connection(("127.0.0.1", int(sys.stdin.readline())), timeout=15) as third:
        receive(third, 2, saved, retired)
    print("PASS resumed=3+2 accepted=1+2", flush=True)
