"""MQTT stand-ins for tests: a paho client stand-in and a minimal MQTT server. Also the Home
Assistant availability check."""

import json
import socket
import struct
import threading

import jinja2


class FakeBroker:
    """paho client stand-in that keeps the last retained payload of each topic on the broker.

    An empty retained payload removes the topic, as on a real broker. While disconnected,
    a publish is lost, as a QoS 0 publish in paho. reconnect() calls on_connect, as paho
    does after a successful connect.

    publish() changes the broker at once, in the thread that calls it. FakeBroker does not
    model the write path of paho: the packet queue, and the thread that writes the packets
    to the socket.
    """

    def __init__(self, broker_retained=None):
        self.retained = dict(broker_retained or {})
        self.published = []
        self.connected = True
        self.on_connect = None

    def publish(self, topic, payload=None, qos=0, retain=False):
        if qos != 0:
            raise ValueError(f"FakeBroker models QoS 0 only, got qos={qos} on {topic}")
        if not self.connected:
            return
        self.published.append((topic, payload))
        if retain:
            if payload == "" or payload is None:
                self.retained.pop(topic, None)
            else:
                self.retained[topic] = payload

    def config(self, topic):
        """Return the retained discovery config on topic as a dict."""
        return json.loads(self.retained[topic])

    def reconnect(self):
        self.connected = True
        self.on_connect(self, None, {"session present": 0}, 0)

    # hc2mqtt calls these during setup. They have no effect here.
    def will_set(self, *args, **kwargs):
        pass

    def connect(self, *args, **kwargs):
        pass

    def subscribe(self, *args, **kwargs):
        pass

    def loop_start(self):
        # A network thread that stops at once. hc2mqtt then exits with SystemExit(1).
        self._thread = threading.Thread(target=lambda: None)
        self._thread.start()


class MqttServer:
    """MQTT 3.1.1 server on a local TCP port for a real paho client. It accepts one connection.

    It answers CONNECT with CONNACK. It records each PUBLISH as (topic, payload) and counts each
    SUBSCRIBE, in the order of the bytes on the socket. It ignores all other packets.
    """

    def __init__(self):
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        self.published = []
        self.subscribes = 0
        self._changed = threading.Condition()
        self._conn = None
        threading.Thread(target=self._serve, daemon=True).start()

    def wait_for(self, predicate, timeout=5):
        """Wait until predicate() is true. Return False after timeout seconds."""
        with self._changed:
            return self._changed.wait_for(predicate, timeout)

    def close(self):
        self._listener.close()
        if self._conn is not None:
            self._conn.close()

    def _serve(self):
        try:
            self._conn, _ = self._listener.accept()
            while True:
                header = self._read(1)[0]
                body = self._read(self._read_remaining_length())
                self._handle(header, body)
        except (OSError, EOFError):
            pass

    def _read(self, size):
        data = b""
        while len(data) < size:
            chunk = self._conn.recv(size - len(data))
            if not chunk:
                raise EOFError
            data += chunk
        return data

    def _read_remaining_length(self):
        length, shift = 0, 0
        while True:
            byte = self._read(1)[0]
            length |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                return length

    def _handle(self, header, body):
        packet_type = header >> 4
        if packet_type == 1:  # CONNECT
            self._conn.sendall(b"\x20\x02\x00\x00")
            return
        with self._changed:
            if packet_type == 3:  # PUBLISH
                (topic_length,) = struct.unpack("!H", body[:2])
                topic_end = 2 + topic_length
                topic = body[2:topic_end].decode()
                # A PUBLISH with QoS 1 or 2 has a packet identifier after the topic.
                payload_start = topic_end + (2 if header & 0x06 else 0)
                self.published.append((topic, body[payload_start:].decode()))
            elif packet_type == 8:  # SUBSCRIBE
                self.subscribes += 1
            self._changed.notify_all()


def entity_available(config, broker_retained):
    """Return True if HA shows the entity of a discovery config as available.

    HA marks an entity with availability_mode "all" available only when each
    availability topic has a payload that matches payload_available, after the
    entry's value_template is applied. HA ignores a payload that matches neither
    payload_available nor payload_not_available, so such a payload fails the test.
    """
    assert config.get("availability_mode") == "all"
    available = True
    for entry in config["availability"]:
        payload = broker_retained.get(entry["topic"])
        if payload is None:
            available = False
            continue
        if "value_template" in entry:
            payload = jinja2.Template(entry["value_template"]).render(value=payload)
        online = entry.get("payload_available", "online")
        offline = entry.get("payload_not_available", "offline")
        assert payload in (online, offline), f"HA ignores {payload!r} on {entry['topic']}"
        available = available and payload == online
    return available
