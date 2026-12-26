"""Independent AMQP 1.0 expiry check using Proton's native message codec."""

import sys
import time

import proton
from proton import Delivery, Message
from proton.reactor import AtLeastOnce
from proton.utils import BlockingConnection


def check(connection):
    sender = connection.create_sender("expiry", options=AtLeastOnce())
    # Proton exposes both TTL and Unix timestamps in seconds. Whole seconds
    # make the properties comparison independent of float truncation.
    now = int(time.time())
    deadline = now + 30
    cases = [
        Message(body="elapsed-ttl", ttl=0.05),
        Message(body="past", expiry_time=now - 30),
        Message(body="earlier-absolute", ttl=60, expiry_time=now - 30),
        Message(body="earlier-relative", ttl=0.05, expiry_time=deadline),
        Message(body="live-ttl", ttl=60),
        Message(body="live-both", ttl=60, expiry_time=deadline),
        Message(body="live-absolute", expiry_time=deadline),
    ]
    for message in cases:
        delivery = sender.send(message, timeout=5)
        assert delivery.remote_state == Delivery.ACCEPTED, message.body

    # Keep the queue without consumers for longer than the short TTL.
    time.sleep(0.25)
    receiver = connection.create_receiver("expiry", credit=3, options=AtLeastOnce())
    for expected in cases[-3:]:
        actual = receiver.receive(timeout=5)
        assert actual.body == expected.body, (actual.body, expected.body)
        assert actual.expiry_time == expected.expiry_time, actual.expiry_time
        if expected.body == "live-ttl":
            assert 0 < actual.ttl <= 59.9, actual.ttl
        elif expected.body == "live-both":
            assert 0 < actual.ttl <= 30, actual.ttl
        else:
            assert actual.ttl == 0, actual.ttl
        receiver.accept()
    receiver.close()
    sender.close()
    print("PASS accepted=7 expired=4 delivered=3", flush=True)


if __name__ == "__main__":
    assert proton.VERSION == (0, 40, 0), proton.VERSION
    connection = BlockingConnection(sys.argv[1], timeout=5, sasl_enabled=False)
    try:
        check(connection)
    finally:
        connection.close()
