"""Independent level 4 and level 5 peer used by the TCP and optional Gaoxy checks."""
import queue
import sys

import paho.mqtt.client as mqtt


def check(transport, port, protocol):
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2, protocol=protocol,
        client_id=f"paho-{transport}-{int(protocol)}", transport=transport,
    )
    events = queue.Queue()
    client.on_connect = lambda c, u, flags, reason, p: events.put(("connect", reason.value))
    client.on_subscribe = lambda c, u, mid, reasons, p: events.put(("sub", reasons[0].value))
    client.on_message = lambda c, u, msg: events.put(("msg", msg.qos, msg.payload))
    client.on_unsubscribe = lambda *args: events.put(("unsub",))
    client.connect("127.0.0.1", port, keepalive=30)
    client.loop_start()
    try:
        assert events.get(timeout=3) == ("connect", 0)
        client.subscribe("paho/topic", 2)
        assert events.get(timeout=3) == ("sub", 2)
        for qos in (0, 1, 2):
            data = bytes([42, qos])
            op = client.publish("paho/topic", data, qos=qos)
            op.wait_for_publish(3)
            assert op.is_published()
            assert events.get(timeout=3) == ("msg", qos, data)
        client.unsubscribe("paho/topic")
        assert events.get(timeout=3) == ("unsub",)
    finally:
        client.disconnect()
        client.loop_stop()
    print(transport, int(protocol), "passed", flush=True)


if __name__ == "__main__":
    for version in (mqtt.MQTTv311, mqtt.MQTTv5):
        check(sys.argv[1], int(sys.argv[2]), version)
