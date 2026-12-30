"""Two-protocol Linux SIGKILL drill with independent peers and local ledgers."""
import argparse
from contextlib import contextmanager
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import time
import uuid

import paho.mqtt.client as mqtt
from proton import Described, symbol, ubyte, uint, ulong, ushort
from proton.reactor import AtLeastOnce
from proton.utils import BlockingConnection

from receipt_ledger import reconcile, require

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "apps/graviton_mq/test/support"))
from amqp10_publication_window_peer import accepted
from amqp10_resume_peer import (ATTACH, DETACH, DISPOSITION, FLOW, HEADER, OPEN,
                                begin_session, expect, read, send)
from amqp10_target_peer import transfer

COUNT = 8
VERSION = (ROOT / "VERSION").read_text().strip()


def record(data):
    return dict(id=data.split(b"|")[0].decode("ascii"), sha256=hashlib.sha256(data).hexdigest())


def append(path, row):
    with path.open("ab") as output:
        output.write(json.dumps(row).encode() + b"\n")
        output.flush()
        os.fsync(output.fileno())


def seal(path, **flags):
    body = path.read_bytes()
    append(path, dict(rows=body.count(b"\n") - 1, sha256=hashlib.sha256(body).hexdigest(), **flags))


@contextmanager
def broker(root, run, crash=False):
    build = ROOT / "_build" / os.getenv("MIX_ENV", "dev") / "lib/*/ebin"
    cmd = ["elixir", "-pa", build, HERE / "receipt_crash.exs", root, VERSION, run, str(COUNT)]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as child:
        def response():
            deadline = time.monotonic() + 25
            while select.select([child.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                line = child.stdout.readline(1024)
                require(line, "broker exited unexpectedly")
                if line.startswith((b"READY ", b"CHECKED ")):
                    return line.decode().strip()
            raise TimeoutError("broker timed out")

        def check(stage):
            child.stdin.write((stage + "\n").encode())
            require(response() == "CHECKED " + stage, "broker status mismatch at " + stage)
            print("BROKER", stage, flush=True)

        try:
            ready, pid, mqtt_port, amqp_port = response().split()
            require(ready == "READY" and int(pid) == child.pid, "unexpected child")
            yield int(mqtt_port), int(amqp_port), check
            require(child.poll() is None, "broker exited before shutdown")
            if crash:
                child.kill()
                require(child.wait(timeout=10) == -signal.SIGKILL, "missing SIGKILL")
                print("SIGKILL verified", flush=True)
            else:
                child.stdin.close()
                require(child.wait(timeout=15) == 0, "restart cleanup failed")
        finally:
            if child.poll() is None:
                child.kill()


# Paho 2.1.0's public QoS 2 callback exposes PUBCOMP only.
class Peer(mqtt.Client):
    def _handle_pubrec(self):
        packet = self._in_packet["packet"]
        require(len(packet) == 2 or (len(packet) > 2 and packet[2] == 0), "PUBREC")
        self.pubrec.add(int.from_bytes(packet[:2], "big"))
        return super()._handle_pubrec()


def paho(port, action, path=None, messages=()):
    sender = action == "send"
    client = Peer(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5,
                  client_id="publisher" if sender else "reader")
    client.pubrec = set()
    connected, subscribed, delivered, pending = [], [], [], {}

    def on_connect(_client, _userdata, flags, reason, _props):
        require(reason.value == 0 and flags.session_present == (action == "receive"), "CONNACK")
        connected.append(True)

    def on_publish(_client, _userdata, mid, reason, _props):
        require(reason.value == 0, "publish refused")
        data, qos = pending.pop(mid)
        require((mid in client.pubrec) == (qos == 2), "PUBREC mismatch")
        append(path, dict(record(data), outcome="confirmed"))

    def on_message(_client, _userdata, message):
        require(message.topic == "orders" and message.qos in (1, 2), "unexpected MQTT route")
        append(path, record(message.payload))
        delivered.append(message.qos)

    def wait(done):
        deadline = time.monotonic() + 15
        while not done():
            require(time.monotonic() < deadline and client.loop(timeout=0.05) == 0, "MQTT timeout")

    client.on_connect, client.on_publish, client.on_message = on_connect, on_publish, on_message
    client.on_subscribe = lambda c, u, m, reasons, p: subscribed.extend(r.value for r in reasons)
    props = mqtt.Properties(mqtt.PacketTypes.CONNECT)
    props.SessionExpiryInterval = 0 if sender else 300
    client.connect("127.0.0.1", port, clean_start=action != "receive", properties=props)
    try:
        wait(lambda: connected)
        if action == "seed":
            require(client.subscribe("orders", qos=2)[0] == 0, "subscribe")
            wait(lambda: subscribed)
            require(subscribed == [2], "SUBACK")
        elif sender:
            for index, data in enumerate(messages):
                qos = 1 + index % 2
                sent = client.publish("orders", data, qos=qos)
                require(sent.rc == 0, "publish")
                pending[sent.mid] = data, qos
            wait(lambda: not pending)
        else:
            wait(lambda: len(delivered) >= COUNT and not client.want_write())
            require(delivered.count(1) == delivered.count(2) == COUNT // 2, "QoS mismatch")
    finally:
        client.disconnect()


def publish(port, path, messages):
    with socket.create_connection(("127.0.0.1", port), timeout=15) as sock:
        sock.sendall(HEADER)
        require(read(sock, 8) == HEADER, "header")
        send(sock, 0, OPEN, ["ledger", None, uint(16384), ushort(8)])
        expect(sock, OPEN, 0)
        remote, _ = begin_session(sock, 0)
        handle = uint(2)
        target = Described(ulong(0x29), ["orders", uint(2), symbol("link-detach"), uint(120)])
        send(sock, 0, ATTACH, ["orders", handle, False, ubyte(0), ubyte(1),
                              Described(ulong(0x28), []), target, None, False, uint(0)])
        _, attach, _ = expect(sock, ATTACH, remote)
        require(attach[2] is True and attach[4] == 1 and attach[6].value == target.value, "Target")
        _, flow, _ = expect(sock, FLOW, remote)
        require(flow[4] == attach[1] and flow[6] == COUNT, "credit")
        for i, data in enumerate(messages, 1):
            transfer(sock, 0, [handle, uint(i), str(i).encode(), uint(0), False, False],
                     b"\x00\x53\x75\xa0" + bytes([len(data)]) + data)
        accepted(sock, remote, messages, 1)
        for data in messages:
            append(path, dict(record(data), outcome="confirmed"))
        send(sock, 0, DISPOSITION, [False, uint(1), uint(COUNT), True, Described(ulong(0x24), [])])
        send(sock, 0, DETACH, [handle, True])
        # A session FLOW can precede DETACH after sender settlement.
        for _ in range(COUNT + 2):
            _, fields, _ = expect(sock, (FLOW, DETACH), remote)
            if fields[1] is True:
                require(fields[0] == attach[1] and not any(fields[2:]), "closed detach")
                break
        else:
            raise TimeoutError("missing closed detach")


def receive(port, path):
    conn = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=15, sasl_enabled=False)
    try:
        receiver = conn.create_receiver("orders", credit=COUNT, options=AtLeastOnce())
        for _ in range(COUNT):
            message = receiver.receive(timeout=10)
            append(path, record(bytes(message.body)))
            receiver.accept()
        receiver.close()
    finally:
        conn.close()


def main(root):
    require(__debug__, "run without Python optimization for peer assertions")
    require(version("paho-mqtt") == "2.1.0" and version("python-qpid-proton") == "0.40.0",
            "use the pinned peer environment")
    root.mkdir(mode=0o700)
    run = uuid.uuid4().hex
    identities = {p: dict(run=run, protocol=p, stream=run + "." + p, version=VERSION)
                  for p in ("amqp10", "mqtt5")}
    for protocol, identity in identities.items():
        for kind in ("deliveries", "receipts"):
            append(root / f"{protocol}-{kind}.jsonl", dict(identity, kind=kind))
    with broker(root, run, crash=True) as (m, a, check):
        paho(m, "seed")
        check("seed")
        for protocol in identities:
            messages = [f"{run}.{protocol}.{i}|sample-{i}".encode() for i in range(COUNT)]
            path = root / f"{protocol}-receipts.jsonl"
            for data in messages:
                append(root / "plan.jsonl", dict(record(data), protocol=protocol))
            if protocol == "amqp10":
                publish(a, path, messages)
            else:
                paho(m, "send", path, messages)
            seal(path)
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        check("full")
    with broker(root, run) as (m, a, check):
        check("full")
        receive(a, root / "amqp10-deliveries.jsonl")
        paho(m, "receive", root / "mqtt5-deliveries.jsonl")
        check("empty")
    for protocol, identity in identities.items():
        deliveries = root / f"{protocol}-deliveries.jsonl"
        seal(deliveries, drained=True)
        result = reconcile(root / f"{protocol}-receipts.jsonl", deliveries, identity, COUNT, COUNT)
        print(json.dumps(result), flush=True)
        require(result["status"] == "matched" and result["duplicates"] == 0, "recovery mismatch")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    main(parser.parse_args().output.absolute())
