#!/usr/bin/env python3
# Contact Bosh-Siemens Home Connect devices
# and connect their messages to the mqtt server
import json
import os
import signal
import ssl
import sys
import time
from threading import Event, Lock, Thread

import click
import click_config_file
import paho.mqtt.client as mqtt

from HADiscovery import publish_ha_discovery
from HCDevice import HCDevice, feature_writable
from HCSocket import HCSocket
from utils import availability_topic, clean_international_text, now


def hcprint(*args):
    print(now(), *args, flush=True)


class RetainedTopics:
    """The last payload that hcpy published on each retained topic of one kind, for one device.

    publish() stores a payload and publishes it in one step under the lock. republish()
    publishes all stored payloads under the same lock. Thus a republish and a new value cannot
    interleave, and the newest payload of a topic is the last payload that goes to paho.
    """

    def __init__(self, client, lock):
        self._client = client
        self._lock = lock
        self._payloads = {}

    def publish(self, topic, payload):
        """Store the payload of topic, and publish it retained with QoS 0."""
        with self._lock:
            self._payloads[topic] = payload
            self._client.publish(topic, payload, retain=True)

    def get(self, topic):
        """Return the stored payload of topic, or None."""
        return self._payloads.get(topic)

    def republish(self):
        with self._lock:
            for topic, payload in self._payloads.items():
                self._client.publish(topic, payload, retain=True)


class RetainedMessages:
    """The retained messages of one device: the device LWT, the HA discovery configs, the
    state values and the availability levels. The four RetainedTopics share one lock.

    The publishes use QoS 0. paho drops a QoS 0 publish while MQTT is disconnected, and a
    publish that it queued for a connection that drops. on_connect calls republish() after
    each connect, so the broker gets all retained messages of the device again. The stored
    payloads are not a record of what the broker received.
    """

    def __init__(self, client):
        self._client = client
        lock = Lock()
        self.lwt = RetainedTopics(client, lock)
        self.discovery = RetainedTopics(client, lock)
        self.state = RetainedTopics(client, lock)
        self.availability = RetainedTopics(client, lock)

    def publish_event(self, topic, payload):
        """Publish an event retained, and do not store it.

        An event is a notification, not a current value. HA fires an event entity for each
        message that it gets without the retain flag, so a republish of an event would run the
        automations of the event again.
        """
        self._client.publish(topic, payload, retain=True)

    def republish(self):
        for topics in (self.lwt, self.discovery, self.state, self.availability):
            topics.republish()


def handle_device_message(msg, mydevice, retained, mqtt_topic, name, debug=False):
    """Process a device message: update state, publish only changed keys to MQTT."""
    if msg is None or len(msg) == 0:
        return

    if debug:
        hcprint(name, msg)

    changed = {}
    events = {}

    for key in msg.keys():
        val = msg.get(key, None)

        # Dont persist event to the device state
        if ".Event." in key:
            event_type = {"event_type": val}
            events[key] = event_type
            continue

        # Don't store None for keys we haven't seen yet.
        if key not in mydevice.state and val is None:
            continue
        mydevice.state[key] = val

        # Diff against what was last published, not what's in state. Only the thread of the
        # device changes retained, so this read needs no lock.
        topic = f"{mqtt_topic}/state/{key.lower().replace('.', '_')}"
        payload = str(json.dumps(val) if isinstance(val, dict) else val)
        if retained.state.get(topic) != payload:
            changed[topic] = payload

    if not changed and not events:
        return

    for key, value in events.items():
        event_topic_name = key.lower().replace(".", "_")
        hcprint(
            name,
            f"publish to {mqtt_topic}/event/{event_topic_name}",
        )
        retained.publish_event(f"{mqtt_topic}/event/{event_topic_name}", json.dumps(value))
    if changed:
        if debug:
            hcprint(name, f"publishing {len(changed)} changed keys: {json.dumps(changed)}")
        for topic, payload in changed.items():
            retained.state.publish(topic, payload)


def publish_availability(mydevice, retained, mqtt_topic):
    """Publish the availability level of each feature that differs from the stored one."""
    for key, level in mydevice.availability().items():
        topic = availability_topic(mqtt_topic, key)
        # Only the thread of the device changes retained, so this read needs no lock.
        if retained.availability.get(topic) != level:
            retained.availability.publish(topic, level)


class SeenWritable:
    """The names of the seen-writable features of each device.

    A seen-writable feature is a feature that hcpy has seen with access readWrite or
    writeOnly, in devices.json or in a description change. hcpy adds names and never
    removes them, so discovery keeps the component of a writable feature when the device
    makes the feature read-only. The file at path keeps the names across restarts as
    {"<device name>": ["<feature name>", ...]}. If the file is missing or cannot be read,
    hcpy starts with no names and replaces the file when it adds a name. If hcpy cannot
    write the file, it keeps the names in memory.
    """

    def __init__(self, path):
        self.path = path
        self.lock = Lock()
        self.names = {}
        try:
            with open(path, "r") as f:
                data = json.load(f)
            if not isinstance(data, dict) or not all(
                isinstance(names, list) and all(isinstance(n, str) for n in names)
                for names in data.values()
            ):
                raise ValueError('expected {"<device name>": ["<feature name>", ...]}')
            self.names = {device: set(names) for device, names in data.items()}
        except FileNotFoundError:
            pass
        except Exception as e:
            hcprint(f"ERROR cannot read {path}, starting with no seen-writable features: {e}")

    def get(self, device_name):
        with self.lock:
            return frozenset(self.names.get(device_name, ()))

    def add(self, device_name, names):
        """Add names to device_name. Write the file when a name is new."""
        with self.lock:
            known = self.names.setdefault(device_name, set())
            if names <= known:
                return
            known |= names
            data = {device: sorted(names) for device, names in self.names.items()}
            try:
                tmp_path = f"{self.path}.tmp"
                with open(tmp_path, "w") as f:
                    json.dump(data, f, indent=2, sort_keys=True)
                os.replace(tmp_path, self.path)
            except OSError as e:
                hcprint(
                    f"ERROR cannot write {self.path}, seen-writable features are lost on exit: {e}"
                )


@click.command()
@click.option("-d", "--devices_file", default="config/devices.json")
@click.option("-h", "--mqtt_host", default="localhost")
@click.option("-p", "--mqtt_prefix", default="homeconnect/")
@click.option("--mqtt_port", default=1883, type=int)
@click.option("--mqtt_username")
@click.option("--mqtt_password")
@click.option("--mqtt_ssl", is_flag=True)
@click.option("--mqtt_cafile")
@click.option("--mqtt_certfile")
@click.option("--mqtt_keyfile")
@click.option("--mqtt_clientname", default="hcpy1")
@click.option("--domain_suffix", default="")
@click.option("--debug/--no-debug", default=False)
@click.option("--ha-discovery", is_flag=True)
@click.option("--discovery_file", default="config/discovery.yaml")
@click.option("--events_as_sensors", is_flag=True)
@click_config_file.configuration_option()
def hc2mqtt(
    devices_file: str,
    mqtt_host: str,
    mqtt_prefix: str,
    mqtt_port: int,
    mqtt_username: str,
    mqtt_password: str,
    mqtt_ssl: bool,
    mqtt_cafile: str,
    mqtt_certfile: str,
    mqtt_keyfile: str,
    mqtt_clientname: str,
    domain_suffix: str,
    debug: bool,
    ha_discovery: bool,
    discovery_file: str,
    events_as_sensors: bool,
):

    def on_connect(client, userdata, flags, rc):
        if rc == 5:
            hcprint(f"ERROR MQTT connection failed: unauthorized - {rc}")
        elif rc == 0:
            hcprint(f"MQTT connection established: {rc}")
            client.publish(f"{mqtt_prefix}LWT", payload="online", qos=0, retain=True)
            # The broker can miss a publish or lose all retained messages. Thus publish the
            # retained messages of each device again.
            for retained in retained_per_device:
                retained.republish()
            # Re-subscribe to all device topics on reconnection
            for device in devices:
                cleaned_name = clean_international_text(device["name"])
                mqtt_set_topic = f"{mqtt_prefix}{cleaned_name}/set"
                hcprint(device["name"], f"set topic: {mqtt_set_topic}")
                client.subscribe(mqtt_set_topic)
                for value in device["features"]:
                    # If the device has the ActiveProgram feature it allows programs to be started
                    # and scheduled via /ro/activeProgram
                    if "name" in device["features"][value]:
                        if "BSH.Common.Root.ActiveProgram" == device["features"][value]["name"]:
                            mqtt_active_program_topic = (
                                f"{mqtt_prefix}{cleaned_name}/activeProgram"
                            )
                            hcprint(device["name"], f"program topic: {mqtt_active_program_topic}")
                            client.subscribe(mqtt_active_program_topic)
                        # If the device has the SelectedProgram feature it allows programs to be
                        # selected via /ro/selectedProgram
                        if "BSH.Common.Root.SelectedProgram" == device["features"][value]["name"]:
                            mqtt_selected_program_topic = (
                                f"{mqtt_prefix}{cleaned_name}/selectedProgram"
                            )
                            hcprint(
                                device["name"], f"program topic: {mqtt_selected_program_topic}"
                            )
                            client.subscribe(mqtt_selected_program_topic)
        else:
            hcprint(f"ERROR MQTT connection failed: {rc}")

    def on_disconnect(client, userdata, rc):
        hcprint(f"ERROR MQTT client disconnected: {rc}")

    def on_message(client, userdata, msg):
        mqtt_state = msg.payload.decode()
        mqtt_topic = msg.topic.split("/")
        hcprint(f"{msg.topic} received mqtt message {mqtt_state}")

        try:
            if len(mqtt_topic) >= 2:
                device_name = mqtt_topic[-2]
                topic = mqtt_topic[-1]
            else:
                raise Exception(f"Invalid mqtt topic {msg.topic}.")

            try:
                msg = json.loads(mqtt_state)
            except ValueError as e:
                raise ValueError(f"Invalid JSON in message: {mqtt_state}.") from e

            if topic == "set":
                resource = "/ro/values"
            elif topic == "activeProgram":
                resource = "/ro/activeProgram"
            elif topic == "selectedProgram":
                resource = "/ro/selectedProgram"
            else:
                raise Exception(f"Payload topic {topic} is unknown.")

            if dev[device_name].connected:
                dev[device_name].get(resource, 1, "POST", msg)
            else:
                hcprint(device_name, "ERROR cant send message as websocket is not connected")
        except Exception as e:
            print(now(), device_name, "ERROR", e, file=sys.stderr, flush=True)

    masked_password = "***" if mqtt_password else None
    click.echo(
        f"Hello {devices_file=} {mqtt_host=} {mqtt_prefix=} "
        f"{mqtt_port=} {mqtt_username=} mqtt_password={masked_password!r} "
        f"{mqtt_ssl=} {mqtt_cafile=} {mqtt_certfile=} {mqtt_keyfile=} {mqtt_clientname=}"
        f"{domain_suffix=} {debug=} {ha_discovery=}"
    )

    with open(devices_file, "r") as f:
        devices = json.load(f)

    client = mqtt.Client(mqtt_clientname)

    if mqtt_username and mqtt_password:
        client.username_pw_set(mqtt_username, mqtt_password)

    if mqtt_ssl:
        if mqtt_cafile and mqtt_certfile and mqtt_keyfile:
            client.tls_set(
                ca_certs=mqtt_cafile,
                certfile=mqtt_certfile,
                keyfile=mqtt_keyfile,
                cert_reqs=ssl.CERT_REQUIRED,
            )
        else:
            client.tls_set(cert_reqs=ssl.CERT_NONE)

    client.will_set(f"{mqtt_prefix}LWT", payload="offline", qos=0, retain=True)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    retained_per_device = []  # One RetainedMessages for each device. on_connect republishes them.
    client.connect(host=mqtt_host, port=mqtt_port, keepalive=70)
    # After loop_start(), publish() only adds the packet to the queue of paho, and only the
    # network thread of paho writes to the socket. If two threads write to the socket, packets
    # can go out in the wrong order or with mixed bytes. Thus call loop_start() before the
    # device threads start.
    client.loop_start()

    shutdown = Event()
    seen_writable = SeenWritable(os.path.join(os.path.dirname(devices_file), "seen_writable.json"))

    for device in devices:
        mqtt_topic = mqtt_prefix + clean_international_text(device["name"])
        retained = RetainedMessages(client)
        retained_per_device.append(retained)
        thread = Thread(
            target=client_connect,
            args=(
                retained,
                device,
                mqtt_topic,
                domain_suffix,
                debug,
                seen_writable,
                shutdown,
                ha_discovery,
                discovery_file,
                events_as_sensors,
            ),
            daemon=True,
        )
        thread.start()

    def handle_exit(signum, frame):
        shutdown.set()
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, handle_exit)
    signal.signal(signal.SIGINT, handle_exit)
    # loop_start() of paho 1.6.1 sets client._thread. hcpy does not stop that thread, so it stops
    # only on an exception. Then hcpy exits with an error code. handle_exit runs during join().
    client._thread.join()
    hcprint("ERROR MQTT network thread stopped")
    sys.exit(1)


global dev
dev = {}


def client_connect(
    retained,
    device,
    mqtt_topic,
    domain_suffix,
    debug,
    seen_writable,
    shutdown=None,
    ha_discovery=False,
    discovery_file=None,
    events_as_sensors=False,
):
    host = device["host"]
    name = device["name"]
    mydevice = None
    # The seen-writable features that the last successful discovery of this connection used.
    # None until discovery succeeds on the connection.
    discovered_writable = None
    # HCDevice changes the access in device["features"] with description changes, so keep
    # the access in devices.json that decides between button and switch.
    write_only_names = frozenset(
        feature["name"]
        for feature in device["features"].values()
        if "name" in feature and feature.get("access", "").lower() == "writeonly"
    )
    # No HCDevice of this process has changed the features yet, so they hold the access in
    # devices.json.
    seen_writable.add(
        name,
        {
            feature["name"]
            for feature in device["features"].values()
            if "name" in feature and feature_writable(feature)
        },
    )

    def on_message(msg):
        nonlocal discovered_writable
        try:
            handle_device_message(msg, mydevice, retained, mqtt_topic, name, debug)
            seen_writable.add(name, mydevice.writable_features())
            # Availability levels and discovery wait until the device has answered all
            # reconnect requests of this connection. Then the features hold the access of this
            # connection, and the state holds the device info for the HA device registry. If
            # the device answers the info request with an error code, the device data in the
            # discovery configs has no MAC address, versions or serial number.
            if not mydevice.reconnect_requests_answered():
                return
            publish_availability(mydevice, retained, mqtt_topic)
            # Discovery runs when the seen-writable features differ from the ones that the last
            # successful discovery of this connection used. Thus it runs on the first message
            # after the wait, after a feature becomes seen-writable, and after a discovery that
            # raised an exception.
            writable = seen_writable.get(name)
            if ha_discovery and writable != discovered_writable:
                publish_ha_discovery(
                    discovery_file,
                    device,
                    mydevice.state,
                    retained.discovery,
                    mqtt_topic,
                    events_as_sensors,
                    writable,
                    write_only_names,
                )
                discovered_writable = writable
        except Exception as e:
            print(repr(e))

    def on_open(ws):
        retained.lwt.publish(f"{mqtt_topic}/LWT", "online")

    def on_close(ws, code, message):
        retained.lwt.publish(f"{mqtt_topic}/LWT", "offline")
        hcprint(device["name"], "websocket closed, reconnecting...")

    retry_delay = 5
    while not (shutdown and shutdown.is_set()):
        try:
            ws = HCSocket(host, device["key"], device.get("iv", None), domain_suffix, debug)
            mydevice = HCDevice(ws, device, debug)
            discovered_writable = None  # Re-publish discovery on each new connection.
            dev[clean_international_text(name)] = mydevice
            hcprint(name, f"connecting to {host}")
            mydevice.run_forever(on_message=on_message, on_open=on_open, on_close=on_close)
            hcprint(name, f"not connected {host}")
            retry_delay = 5
        except Exception as e:
            print(now(), device["name"], "ERROR", e, file=sys.stderr, flush=True)
            retained.lwt.publish(f"{mqtt_topic}/LWT", "offline")

        hcprint(name, f"reconnecting in {retry_delay}s")
        if shutdown:
            shutdown.wait(retry_delay)
        else:
            time.sleep(retry_delay)
        retry_delay = min(retry_delay * 2, 60)


if __name__ == "__main__":
    hc2mqtt(auto_envvar_prefix="HCPY")
