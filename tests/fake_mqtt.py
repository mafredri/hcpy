"""A paho client stand-in with the retained messages of a broker, for tests."""


class FakeBroker:
    """paho client stand-in that keeps the last retained payload of each topic on the broker.

    An empty retained payload removes the topic, as on a real broker. While disconnected,
    a publish is lost, as a QoS 0 publish in paho. reconnect() calls on_connect, as paho
    does after a successful connect.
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

    def loop_forever(self, *args, **kwargs):
        pass
