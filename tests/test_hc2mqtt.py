import copy
import json
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock, patch

import paho.mqtt.client as mqtt
import pytest

from hc2mqtt import (
    RetainedMessages,
    SeenWritable,
    client_connect,
    handle_device_message,
    hc2mqtt,
    publish_availability,
)
from HCDevice import HCDevice
from tests.fake_mqtt import FakeBroker, MqttServer, entity_available


def make_device(state=None):
    """Build a mock device with a .state dict."""
    device = Mock()
    device.state = state if state is not None else {}
    return device


def make_client():
    """Build a mock MQTT client."""
    return Mock()


def make_retained(client, payloads=None):
    """Build a RetainedMessages that stores payloads, as {topic: payload}, as state values."""
    retained = RetainedMessages(client)
    for topic, payload in (payloads or {}).items():
        retained.state.publish(topic, payload)
    client.reset_mock()
    return retained


def published_payloads(client):
    """Return {topic: payload} dict from client.publish calls."""
    return {c.args[0]: c.args[1] for c in client.publish.call_args_list}


TOPIC = "homeconnect/TestOven"
NAME = "TestOven"
DOOR_TOPIC = f"{TOPIC}/state/bsh_common_status_doorstate"


@patch("hc2mqtt.hcprint")
class TestNoop:
    def test_none_message(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)
        handle_device_message(None, device, retained, TOPIC, NAME)
        client.publish.assert_not_called()

    def test_empty_message(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)
        handle_device_message({}, device, retained, TOPIC, NAME)
        client.publish.assert_not_called()

    def test_all_values_unchanged(self, _hcprint):
        """When every key in the message matches the stored state payload, nothing publishes."""
        client = make_client()
        device = make_device({"BSH.Common.Status.DoorState": "Closed"})
        retained = make_retained(client, {DOOR_TOPIC: "Closed"})

        handle_device_message(
            {"BSH.Common.Status.DoorState": "Closed"}, device, retained, TOPIC, NAME
        )
        client.publish.assert_not_called()


@patch("hc2mqtt.hcprint")
class TestFirstPublish:
    def test_all_keys_published_when_published_state_empty(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        msg = {
            "BSH.Common.Status.DoorState": "Closed",
            "BSH.Common.Setting.PowerState": "On",
            "BSH.Common.Status.OperationState": "Ready",
        }
        handle_device_message(msg, device, retained, TOPIC, NAME)

        assert client.publish.call_count == 3
        payloads = published_payloads(client)
        assert payloads[f"{TOPIC}/state/bsh_common_status_doorstate"] == "Closed"
        assert payloads[f"{TOPIC}/state/bsh_common_setting_powerstate"] == "On"
        assert payloads[f"{TOPIC}/state/bsh_common_status_operationstate"] == "Ready"


@patch("hc2mqtt.hcprint")
class TestDiffPublish:
    def test_only_changed_key_published(self, _hcprint):
        client = make_client()
        device = make_device(
            {
                "BSH.Common.Status.DoorState": "Closed",
                "BSH.Common.Setting.PowerState": "On",
                "BSH.Common.Status.OperationState": "Ready",
            }
        )
        retained = make_retained(
            client,
            {
                DOOR_TOPIC: "Closed",
                f"{TOPIC}/state/bsh_common_setting_powerstate": "On",
                f"{TOPIC}/state/bsh_common_status_operationstate": "Ready",
            },
        )

        msg = {
            "BSH.Common.Status.DoorState": "Open",
            "BSH.Common.Setting.PowerState": "On",
            "BSH.Common.Status.OperationState": "Ready",
        }
        handle_device_message(msg, device, retained, TOPIC, NAME)

        assert client.publish.call_count == 1
        payloads = published_payloads(client)
        assert payloads[f"{TOPIC}/state/bsh_common_status_doorstate"] == "Open"


@patch("hc2mqtt.hcprint")
class TestNoneValues:
    def test_none_for_new_key_skipped(self, _hcprint):
        """A new key with None value is not stored or published."""
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message({"BSH.Common.Status.DoorState": None}, device, retained, TOPIC, NAME)

        client.publish.assert_not_called()
        assert "BSH.Common.Status.DoorState" not in device.state
        assert retained.state.get(DOOR_TOPIC) is None

    def test_none_for_existing_key_published(self, _hcprint):
        """An existing key set to None is a real change and gets published."""
        client = make_client()
        device = make_device({"BSH.Common.Status.DoorState": "Closed"})
        retained = make_retained(client, {DOOR_TOPIC: "Closed"})

        handle_device_message({"BSH.Common.Status.DoorState": None}, device, retained, TOPIC, NAME)

        assert client.publish.call_count == 1
        payloads = published_payloads(client)
        assert payloads[f"{TOPIC}/state/bsh_common_status_doorstate"] == "None"
        assert retained.state.get(DOOR_TOPIC) == "None"
        assert device.state["BSH.Common.Status.DoorState"] is None


@patch("hc2mqtt.hcprint")
class TestEvents:
    def test_event_published_to_event_topic(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        msg = {"BSH.Common.Event.ProgramFinished": "Program Finished"}
        handle_device_message(msg, device, retained, TOPIC, NAME)

        assert client.publish.call_count == 1
        topic, payload = client.publish.call_args.args[0], client.publish.call_args.args[1]
        assert topic == f"{TOPIC}/event/bsh_common_event_programfinished"
        assert json.loads(payload) == {"event_type": "Program Finished"}

    def test_event_not_stored_in_state(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        msg = {"BSH.Common.Event.ProgramFinished": "Program Finished"}
        handle_device_message(msg, device, retained, TOPIC, NAME)

        assert "BSH.Common.Event.ProgramFinished" not in device.state

    def test_event_not_stored_in_published_state(self, _hcprint):
        """Events bypass the diff mechanism entirely."""
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        msg = {"BSH.Common.Event.ProgramFinished": "Done"}
        handle_device_message(msg, device, retained, TOPIC, NAME)
        handle_device_message(msg, device, retained, TOPIC, NAME)

        # Event published both times since it's not diffed.
        event_calls = [c for c in client.publish.call_args_list if "event/" in c.args[0]]
        assert len(event_calls) == 2

    def test_mixed_events_and_state(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        msg = {
            "BSH.Common.Status.DoorState": "Closed",
            "BSH.Common.Event.ProgramFinished": "Done",
        }
        handle_device_message(msg, device, retained, TOPIC, NAME)

        payloads = published_payloads(client)
        assert f"{TOPIC}/state/bsh_common_status_doorstate" in payloads
        assert f"{TOPIC}/event/bsh_common_event_programfinished" in payloads
        assert client.publish.call_count == 2


@patch("hc2mqtt.time")
@patch("hc2mqtt.HCSocket")
@patch("hc2mqtt.HCDevice")
@patch("hc2mqtt.publish_ha_discovery")
@patch("hc2mqtt.hcprint")
class TestClientConnectDiscovery:
    """Integration tests for discovery in client_connect."""

    DEVICE = {"host": "h", "name": "test", "key": "k", "features": {}}

    def _make_device(self, messages):
        """Create an HCDevice mock that delivers messages via run_forever."""
        dev = Mock()
        dev.state = {}
        dev.availability.return_value = {}
        dev.writable_features.return_value = set()
        dev.reconnect_requests_answered.return_value = True

        def run_forever(on_message, on_open, on_close):
            for msg in messages:
                on_message(msg)

        dev.run_forever = run_forever
        return dev

    def test_not_fired_when_disabled(
        self, _print, mock_discovery, MockDevice, MockSocket, _time, tmp_path
    ):
        client = make_client()
        MockDevice.return_value = self._make_device(
            [
                {"mac": "AA-BB-CC-DD-EE-FF", "swVersion": "1.0.0"},
            ]
        )
        MockSocket.side_effect = [Mock(), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                RetainedMessages(client),
                self.DEVICE,
                TOPIC,
                "",
                False,
                SeenWritable(str(tmp_path / "seen_writable.json")),
                ha_discovery=False,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert client.publish.call_count >= 1  # State was published.
        mock_discovery.assert_not_called()

    def test_fires_once_per_connection(
        self, _print, mock_discovery, MockDevice, MockSocket, _time, tmp_path
    ):
        client = make_client()
        MockDevice.return_value = self._make_device(
            [
                {"mac": "AA-BB-CC-DD-EE-FF", "swVersion": "1.0.0"},
                {"BSH.Common.Status.DoorState": "Closed"},
            ]
        )
        MockSocket.side_effect = [Mock(), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                RetainedMessages(client),
                self.DEVICE,
                TOPIC,
                "",
                False,
                SeenWritable(str(tmp_path / "seen_writable.json")),
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert client.publish.call_count >= 2  # Both messages were processed.
        assert mock_discovery.call_count == 1

    def test_reruns_after_failed_discovery(
        self, _print, mock_discovery, MockDevice, MockSocket, _time, tmp_path
    ):
        """A feature becomes writable on the second message, and that discovery raises."""
        device = self._make_device([{}, {}, {}])
        device.writable_features.side_effect = [set(), {"X"}, {"X"}]
        MockDevice.return_value = device
        mock_discovery.side_effect = [None, RuntimeError("discovery failed"), None]
        MockSocket.side_effect = [Mock(), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                RetainedMessages(make_client()),
                self.DEVICE,
                TOPIC,
                "",
                False,
                SeenWritable(str(tmp_path / "seen_writable.json")),
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert mock_discovery.call_count == 3
        assert mock_discovery.call_args.args[6] == frozenset({"X"})

    def test_refires_after_reconnect(
        self, _print, mock_discovery, MockDevice, MockSocket, _time, tmp_path
    ):
        MockDevice.side_effect = [
            self._make_device([{"mac": "AA-BB-CC-DD-EE-FF", "swVersion": "1.0.0"}]),
            self._make_device([{"mac": "AA-BB-CC-DD-EE-FF", "swVersion": "1.0.0"}]),
        ]
        MockSocket.side_effect = [Mock(), Mock(), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                RetainedMessages(make_client()),
                self.DEVICE,
                TOPIC,
                "",
                False,
                SeenWritable(str(tmp_path / "seen_writable.json")),
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert mock_discovery.call_count == 2


@patch("hc2mqtt.hcprint")
class TestPayloadFormat:
    """HA sensors consume these MQTT payloads. Verify the str() / json.dumps()
    contract for every type that comes out of parse_values."""

    def test_bool_published_as_string(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message(
            {
                "BSH.Common.Setting.ChildLock": True,
                "BSH.Common.Setting.RemoteStart": False,
            },
            device,
            retained,
            TOPIC,
            NAME,
        )

        payloads = published_payloads(client)
        assert payloads[f"{TOPIC}/state/bsh_common_setting_childlock"] == "True"
        assert payloads[f"{TOPIC}/state/bsh_common_setting_remotestart"] == "False"

    def test_integer_published_as_string(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message(
            {"BSH.Common.Option.RemainingTime": 180}, device, retained, TOPIC, NAME
        )

        payload = client.publish.call_args.args[1]
        assert payload == "180"

    def test_dict_published_as_json(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message(
            {"ipV4": {"ipAddress": "198.51.100.50"}},
            device,
            retained,
            TOPIC,
            NAME,
        )

        payload = client.publish.call_args.args[1]
        assert json.loads(payload) == {"ipAddress": "198.51.100.50"}


@patch("hc2mqtt.hcprint")
class TestDictComparison:
    """Dict values (ipV4, ipV6, Timezone) are compared as their JSON payload.
    These are the only type where equality semantics are non-obvious."""

    def test_same_dict_not_republished(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        msg = {"ipV4": {"ipAddress": "198.51.100.50"}}
        handle_device_message(msg, device, retained, TOPIC, NAME)
        client.reset_mock()

        # Same dict content, different object.
        msg2 = {"ipV4": {"ipAddress": "198.51.100.50"}}
        handle_device_message(msg2, device, retained, TOPIC, NAME)
        client.publish.assert_not_called()

    def test_changed_nested_value_republished(self, _hcprint):
        client = make_client()
        device = make_device({"ipV4": {"ipAddress": "198.51.100.50"}})
        retained = make_retained(client, {f"{TOPIC}/state/ipv4": '{"ipAddress": "198.51.100.50"}'})

        handle_device_message(
            {"ipV4": {"ipAddress": "198.51.100.99"}}, device, retained, TOPIC, NAME
        )

        assert client.publish.call_count == 1


@patch("hc2mqtt.hcprint")
class TestRetainFlag:
    def test_state_published_with_retain(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message(
            {"BSH.Common.Status.DoorState": "Closed"}, device, retained, TOPIC, NAME
        )

        call_kwargs = client.publish.call_args_list[0]
        assert call_kwargs.kwargs.get("retain") is True or (
            len(call_kwargs.args) > 2 and call_kwargs.args[2] is True
        )

    def test_event_published_with_retain(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message(
            {"BSH.Common.Event.ProgramFinished": "Done"}, device, retained, TOPIC, NAME
        )

        call_kwargs = client.publish.call_args_list[0]
        assert call_kwargs.kwargs.get("retain") is True or (
            len(call_kwargs.args) > 2 and call_kwargs.args[2] is True
        )


@patch("hc2mqtt.hcprint")
class TestTopicFormatting:
    def test_dots_replaced_with_underscores(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        handle_device_message(
            {"BSH.Common.Status.DoorState": "Closed"}, device, retained, TOPIC, NAME
        )

        topic = client.publish.call_args_list[0].args[0]
        assert topic == f"{TOPIC}/state/bsh_common_status_doorstate"


@patch("hc2mqtt.hcprint")
class TestSentinel:
    def test_sentinel_distinguishes_never_published_from_none(self, _hcprint):
        """A key published as None should not re-publish when it arrives as None again.
        But a key never published should publish even if the value is None (for existing keys)."""
        client = make_client()
        device = make_device({"BSH.Common.Status.DoorState": "Closed"})
        retained = RetainedMessages(client)

        # First time: None for existing key. Never published, so it's new.
        handle_device_message({"BSH.Common.Status.DoorState": None}, device, retained, TOPIC, NAME)
        assert client.publish.call_count == 1
        assert retained.state.get(DOOR_TOPIC) == "None"
        client.reset_mock()

        # Second time: None again. Already published as None, skip.
        handle_device_message({"BSH.Common.Status.DoorState": None}, device, retained, TOPIC, NAME)
        client.publish.assert_not_called()


EVENT_TOPIC = f"{TOPIC}/event/bsh_common_event_programfinished"
LWT_TOPIC = f"{TOPIC}/LWT"
DEVICE_INFO = {"mac": "AA-BB-CC-DD-EE-FF", "swVersion": "1.0.0"}
DEVICE = {
    "host": "h",
    "name": NAME,
    "key": "k",
    "features": {
        "256": {
            "name": "BSH.Common.Status.DoorState",
            "access": "read",
            "available": "true",
            "refCID": "03",
            "refDID": "80",
            "values": {"0": "Open", "1": "Closed"},
        },
        "540": {
            "name": "BSH.Common.Event.ProgramFinished",
            "access": "read",
            "available": "true",
            "handling": "acknowledge",
            "values": {"0": "Off", "1": "Present", "2": "Confirmed"},
        },
    },
}
DISCOVERY_TOPICS = {
    f"homeassistant/sensor/hcpy/{NAME}_bsh_common_status_doorstate/config",
    f"homeassistant/event/hcpy/{NAME}_bsh_common_event_programfinished/config",
}


def discovery_topics(broker_retained):
    return {topic for topic in broker_retained if topic.startswith("homeassistant/")}


class Hcpy:
    """Run hc2mqtt with a FakeBroker as the paho client and scripted devices.

    Patch Thread, so that the test runs each device thread.
    """

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.broker = FakeBroker()
        # Stand-in for the shutdown Event of hc2mqtt. wait() returns at once.
        self.shutdown = Mock()
        self.shutdown.is_set.return_value = False
        self.started = []
        self.MockDevice = None
        # {feature name: availability level} that HCDevice.availability() returns at each message.
        self.levels = {}

    def record_thread(self, target, args=(), daemon=None):
        thread = Mock()
        thread.target = target
        thread.args = args
        thread.start.side_effect = lambda: self.started.append(thread)
        return thread

    def start(self, devices=(DEVICE,), ha_discovery=False):
        """Run hc2mqtt and return the device threads that it starts."""
        devices_file = self.tmp_path / "devices.json"
        devices_file.write_text(json.dumps(list(devices)))
        discovery_file = self.tmp_path / "discovery.yaml"
        discovery_file.write_text("HA_DISCOVERY_PREFIX: homeassistant\n")
        # An empty config file, so that a config file of the user has no effect.
        config_file = self.tmp_path / "config"
        config_file.write_text("")
        args = [
            "--config",
            str(config_file),
            "--devices_file",
            str(devices_file),
            "--discovery_file",
            str(discovery_file),
        ]
        if ha_discovery:
            args.append("--ha-discovery")
        # The network thread of FakeBroker stops at once, so hc2mqtt exits after it starts the
        # device threads.
        with pytest.raises(SystemExit):
            hc2mqtt.main(args, standalone_mode=False)
        threads, self.started = self.started, []
        return threads

    def run(self, *connections, ha_discovery=False, device=DEVICE):
        """Run hc2mqtt with one device, and run its thread with run_device()."""
        (device_thread,) = self.start(devices=(device,), ha_discovery=ha_discovery)
        self.run_device(device_thread, *connections)

    def run_device(self, device_thread, *connections):
        """Run client_connect for a device, with one websocket connection per script.

        Each script runs while its connection is open. It gets a function that delivers
        one device message. client_connect catches exceptions, so run_device() raises the
        first exception of a script again.
        """

        def make_device(script, last):
            device = Mock()
            device.state = {}
            device.availability.side_effect = lambda: dict(self.levels)
            device.writable_features.return_value = set()
            device.reconnect_requests_answered.return_value = True

            def run_forever(on_message, on_open, on_close):
                on_open(Mock())
                try:
                    script(on_message)
                except Exception as e:
                    errors.append(e)
                    raise
                finally:
                    if last or errors:
                        self.shutdown.is_set.return_value = True

            device.run_forever = run_forever
            return device

        errors = []
        self.shutdown.is_set.return_value = False
        self.MockDevice.side_effect = [
            make_device(script, i == len(connections) - 1) for i, script in enumerate(connections)
        ]
        device_thread.target(*device_thread.args)
        if errors:
            raise errors[0]

    def mqtt_connect(self):
        self.broker.reconnect()


@pytest.fixture
def hcpy(tmp_path):
    harness = Hcpy(tmp_path)
    with ExitStack() as stack:
        stack.enter_context(patch("hc2mqtt.mqtt.Client", return_value=harness.broker))
        stack.enter_context(patch("hc2mqtt.Thread", harness.record_thread))
        stack.enter_context(patch("hc2mqtt.Event", return_value=harness.shutdown))
        stack.enter_context(patch("hc2mqtt.signal.signal"))
        stack.enter_context(patch("hc2mqtt.hcprint"))
        stack.enter_context(patch("hc2mqtt.HCSocket"))
        harness.MockDevice = stack.enter_context(patch("hc2mqtt.HCDevice"))
        yield harness


class TestMqttRepublish:
    """After each MQTT connect, hcpy publishes the retained messages of each device again."""

    def test_state_changed_while_mqtt_down_published_on_connect(self, hcpy):
        def connection(send):
            send({"BSH.Common.Status.DoorState": "Closed"})
            hcpy.broker.connected = False
            send({"BSH.Common.Status.DoorState": "Open"})
            assert hcpy.broker.retained[DOOR_TOPIC] == "Closed"
            hcpy.mqtt_connect()

        hcpy.run(connection)

        assert hcpy.broker.retained[DOOR_TOPIC] == "Open"

    def test_level_changed_while_mqtt_down_published_on_connect(self, hcpy):
        def connection(send):
            hcpy.levels[BT_START] = "available"
            send({"BSH.Common.Status.DoorState": "Closed"})
            hcpy.broker.connected = False
            # A description change that changes only the access gives no state value.
            hcpy.levels[BT_START] = "writable"
            send({})
            assert hcpy.broker.retained[BT_START_TOPIC] == "available"
            hcpy.mqtt_connect()

        hcpy.run(connection)

        assert hcpy.broker.retained[BT_START_TOPIC] == "writable"

    def test_level_of_previous_websocket_connection_published_on_connect(self, hcpy):
        def first(send):
            hcpy.levels[BT_START] = "writable"
            send({})

        def second(send):
            # No message of this connection arrived yet. The broker restarts without
            # persistence.
            hcpy.broker.connected = False
            hcpy.broker.retained.clear()
            hcpy.mqtt_connect()

        hcpy.run(first, second)

        assert hcpy.broker.retained[BT_START_TOPIC] == "writable"

    def test_event_not_published_again_on_connect(self, hcpy):
        """A republish of an event would run the HA automations of the event again."""

        def connection(send):
            send({"BSH.Common.Event.ProgramFinished": "Present"})
            hcpy.mqtt_connect()

        hcpy.run(connection)

        topics = [topic for topic, _ in hcpy.broker.published]
        assert topics.count(LWT_TOPIC) == 2
        assert topics.count(EVENT_TOPIC) == 1

    def test_discovery_while_mqtt_down_published_on_connect(self, hcpy):
        def connection(send):
            hcpy.broker.connected = False
            send(DEVICE_INFO)
            hcpy.mqtt_connect()

        hcpy.run(connection, ha_discovery=True)

        assert discovery_topics(hcpy.broker.retained) == DISCOVERY_TOPICS

    def test_entity_removal_while_mqtt_down_published_on_connect(self, hcpy):
        """Discovery removes the entities that earlier versions made for a command.

        RetainedMessages keeps each empty retained config, so the republish removes the
        entity from a broker that missed the removal.
        """
        old = BUTTON.replace("/button/", "/binary_sensor/")
        hcpy.broker.retained[old] = "{}"
        device = {**DEVICE, "features": {"39": BT_START_FEATURE}}

        def connection(send):
            hcpy.broker.connected = False
            send(DEVICE_INFO)
            hcpy.mqtt_connect()

        hcpy.run(connection, ha_discovery=True, device=device)

        assert BUTTON in hcpy.broker.retained
        assert old not in hcpy.broker.retained

    def test_device_lwt_while_mqtt_down_published_on_connect(self, hcpy):
        hcpy.broker.connected = False

        hcpy.run(lambda send: hcpy.mqtt_connect())

        assert hcpy.broker.retained[LWT_TOPIC] == "online"

    def test_stored_messages_of_each_device_published_on_connect(self, hcpy):
        oven, dryer = hcpy.start(devices=[DEVICE, {**DEVICE, "name": "TestDryer"}])
        hcpy.broker.connected = False
        hcpy.run_device(oven, lambda send: send({"BSH.Common.Status.DoorState": "Closed"}))
        hcpy.run_device(dryer, lambda send: send({"BSH.Common.Status.DoorState": "Open"}))

        hcpy.mqtt_connect()

        assert hcpy.broker.retained[DOOR_TOPIC] == "Closed"
        dryer_door_topic = "homeconnect/TestDryer/state/bsh_common_status_doorstate"
        assert hcpy.broker.retained[dryer_door_topic] == "Open"

    def test_stored_messages_of_previous_websocket_connection_published_on_connect(self, hcpy):
        def first(send):
            send(DEVICE_INFO)
            send({"BSH.Common.Status.DoorState": "Closed"})

        def second(send):
            # No message of this connection arrived yet. The broker restarts without
            # persistence.
            hcpy.broker.connected = False
            hcpy.broker.retained.clear()
            hcpy.mqtt_connect()

        hcpy.run(first, second, ha_discovery=True)

        assert hcpy.broker.retained[DOOR_TOPIC] == "Closed"
        assert discovery_topics(hcpy.broker.retained) == DISCOVERY_TOPICS

    def test_unchanged_value_not_published_again_after_websocket_reconnect(self, hcpy):
        def connection(send):
            send({"BSH.Common.Status.DoorState": "Closed"})

        hcpy.run(connection, connection)

        door = [payload for topic, payload in hcpy.broker.published if topic == DOOR_TOPIC]
        assert door == ["Closed"]

    def test_value_changed_during_websocket_disconnect_published_after_reconnect(self, hcpy):
        hcpy.run(
            lambda send: send({"BSH.Common.Status.DoorState": "Closed"}),
            lambda send: send({"BSH.Common.Status.DoorState": "Open"}),
        )

        door = [payload for topic, payload in hcpy.broker.published if topic == DOOR_TOPIC]
        assert door == ["Closed", "Open"]

    def test_republish_racing_new_value_leaves_newest_on_broker(self, hcpy):
        """The newest payload of a topic is the last payload that goes to the broker.

        The republish starts to publish Closed. Then the device thread delivers Open. The device
        thread must wait until the republish is done.
        """
        republish_publishes_door = threading.Event()
        resume_republish = threading.Event()
        broker_publish = hcpy.broker.publish

        def connection(send):
            send({"BSH.Common.Status.DoorState": "Closed"})
            # paho calls on_connect in its network thread.
            network_thread = threading.Thread(target=hcpy.mqtt_connect, daemon=True)
            device_thread = threading.Thread(
                target=send, args=({"BSH.Common.Status.DoorState": "Open"},), daemon=True
            )

            def publish(topic, payload=None, qos=0, retain=False):
                if threading.current_thread() is network_thread and topic == DOOR_TOPIC:
                    republish_publishes_door.set()
                    resume_republish.wait(timeout=5)
                broker_publish(topic, payload, qos, retain)

            hcpy.broker.publish = publish
            try:
                network_thread.start()
                assert republish_publishes_door.wait(timeout=5)
                device_thread.start()
                device_thread.join(timeout=0.5)
                assert device_thread.is_alive()
            finally:
                resume_republish.set()
                for thread in (network_thread, device_thread):
                    if thread.is_alive():
                        thread.join(timeout=5)

        hcpy.run(connection)

        door = [payload for topic, payload in hcpy.broker.published if topic == DOOR_TOPIC]
        assert door == ["Closed", "Closed", "Open"]
        assert hcpy.broker.retained[DOOR_TOPIC] == "Open"


@patch("hc2mqtt.time")
@patch("hc2mqtt.HCSocket")
@patch("hc2mqtt.HCDevice")
@patch("hc2mqtt.hcprint")
class TestDeviceOfflineRepublish:
    """The offline device LWT that hcpy publishes while MQTT is down goes to the broker on
    the next republish."""

    def test_offline_from_websocket_close(self, _hcprint, MockDevice, MockSocket, _time, tmp_path):
        broker = FakeBroker()
        retained = RetainedMessages(broker)

        def run_forever(on_message, on_open, on_close):
            on_open(Mock())
            broker.connected = False
            on_close(Mock(), None, None)

        MockDevice.return_value.run_forever = run_forever
        MockSocket.side_effect = [Mock(), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                retained,
                DEVICE,
                TOPIC,
                "",
                False,
                SeenWritable(str(tmp_path / "seen_writable.json")),
            )
        assert broker.retained[LWT_TOPIC] == "online"

        broker.connected = True
        retained.republish()

        assert broker.retained[LWT_TOPIC] == "offline"

    def test_offline_from_failed_websocket_connect(
        self, _hcprint, MockDevice, MockSocket, _time, tmp_path
    ):
        broker = FakeBroker()
        broker.connected = False
        retained = RetainedMessages(broker)
        MockSocket.side_effect = [OSError("connection refused"), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                retained,
                DEVICE,
                TOPIC,
                "",
                False,
                SeenWritable(str(tmp_path / "seen_writable.json")),
            )
        assert LWT_TOPIC not in broker.retained

        broker.connected = True
        retained.republish()

        assert broker.retained[LWT_TOPIC] == "offline"


class TestMqttSocketWrites:
    def test_device_thread_does_not_write_to_mqtt_socket(self, tmp_path):
        """If two threads write to the socket, packets can go out in the wrong order or with
        mixed bytes. This test runs hc2mqtt with a real paho client and records each thread that
        writes to the socket.
        """
        server = MqttServer()
        writers = set()
        device_threads = []
        clients = []
        shutdown = threading.Event()
        real_client = mqtt.Client
        real_create_connection = socket.create_connection

        class RecordingSocket:
            def __init__(self, sock):
                self._sock = sock

            def send(self, data):
                writers.add(threading.current_thread())
                return self._sock.send(data)

            def __getattr__(self, name):
                return getattr(self._sock, name)

        def create_connection(*args, **kwargs):
            return RecordingSocket(real_create_connection(*args, **kwargs))

        def make_client(*args, **kwargs):
            clients.append(real_client(*args, **kwargs))
            return clients[-1]

        def run_forever(on_message, on_open, on_close):
            device_threads.append(threading.current_thread())
            # paho writes the SUBSCRIBE of on_connect after on_connect returns.
            if server.wait_for(lambda: server.subscribes == 1):
                on_open(Mock())
                on_message({"BSH.Common.Status.DoorState": "Closed"})
                on_message({"BSH.Common.Status.DoorState": "Open"})
            shutdown.wait(timeout=5)

        devices_file = tmp_path / "devices.json"
        devices_file.write_text(json.dumps([DEVICE]))
        config_file = tmp_path / "config"
        config_file.write_text("")
        args = [
            "--config",
            str(config_file),
            "--devices_file",
            str(devices_file),
            "--mqtt_host",
            "127.0.0.1",
            "--mqtt_port",
            str(server.port),
        ]

        def run_main():
            # hc2mqtt exits with SystemExit when loop_stop() stops the network thread.
            with pytest.raises(SystemExit):
                hc2mqtt.main(args, standalone_mode=False)

        device = Mock()
        device.state = {}
        device.availability.return_value = {}
        device.run_forever = run_forever
        with ExitStack() as stack:
            stack.enter_context(patch.object(socket, "create_connection", create_connection))
            stack.enter_context(patch("hc2mqtt.mqtt.Client", make_client))
            stack.enter_context(patch("hc2mqtt.Event", return_value=shutdown))
            stack.enter_context(patch("hc2mqtt.signal.signal"))
            stack.enter_context(patch("hc2mqtt.hcprint"))
            stack.enter_context(patch("hc2mqtt.HCSocket"))
            stack.enter_context(patch("hc2mqtt.HCDevice", return_value=device))
            main_thread = threading.Thread(target=run_main, daemon=True)
            main_thread.start()
            try:
                assert server.wait_for(lambda: (DOOR_TOPIC, "Open") in server.published)
            finally:
                shutdown.set()
                for client in clients:
                    client.disconnect()
                    client.loop_stop()
                for thread in [main_thread, *device_threads]:
                    thread.join(timeout=5)
                server.close()

        door = [payload for topic, payload in server.published if topic == DOOR_TOPIC]
        assert door == ["Closed", "Open"]
        assert device_threads[0] not in writers


class TestProcessExit:
    """Run hc2mqtt.py as a process with a real paho client."""

    def start(self, tmp_path, devices, server):
        devices_file = tmp_path / "devices.json"
        devices_file.write_text(json.dumps(devices))
        config_file = tmp_path / "config"
        config_file.write_text("")
        env = {k: v for k, v in os.environ.items() if not k.startswith("HCPY_")}
        return subprocess.Popen(
            [
                sys.executable,
                "hc2mqtt.py",
                "--config",
                str(config_file),
                "--devices_file",
                str(devices_file),
                "--mqtt_host",
                "127.0.0.1",
                "--mqtt_port",
                str(server.port),
            ],
            cwd=Path(__file__).parent.parent,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def stop(self, process, server):
        if process.poll() is None:
            process.kill()
        output = process.communicate(timeout=5)[0]
        server.close()
        return output

    def test_exits_with_error_when_mqtt_network_thread_stops(self, tmp_path):
        server = MqttServer()
        # on_connect raises KeyError for a device without features, and the network thread of
        # paho stops. The device thread connects to port 443 on 127.0.0.1.
        device = {"name": NAME, "host": "127.0.0.1", "key": "AAAA"}
        process = self.start(tmp_path, [device], server)
        try:
            returncode = process.wait(timeout=10)
        finally:
            output = self.stop(process, server)

        assert "KeyError: 'features'" in output
        assert returncode == 1

    def test_sigterm_exits_while_mqtt_connected(self, tmp_path):
        server = MqttServer()
        process = self.start(tmp_path, [], server)
        try:
            assert server.wait_for(lambda: ("homeconnect/LWT", "online") in server.published)
            process.send_signal(signal.SIGTERM)
            returncode = process.wait(timeout=5)
        finally:
            self.stop(process, server)

        assert returncode == 128 + signal.SIGTERM


BT_START = "BSH.Common.Command.StartBluetoothPresenceDetection"
BT_START_TOPIC = f"{TOPIC}/availability/bsh_common_command_startbluetoothpresencedetection"
BT_START_FEATURE = {
    "name": BT_START,
    "access": "none",
    "available": "true",
    "refCID": "01",
    "refDID": "00",
}


def hob_message(resource, data, action="NOTIFY"):
    """Return a raw websocket message in the format the hob sends."""
    return json.dumps(
        {"sID": 1, "msgID": 2, "resource": resource, "version": 1, "action": action, "data": data}
    )


def writeonly_change():
    return hob_message(
        "/ro/descriptionChange",
        [{"uid": 39, "parentUID": 261, "access": "WRITEONLY", "value": False}],
    )


def none_change():
    return hob_message("/ro/descriptionChange", [{"uid": 39, "parentUID": 261, "access": "NONE"}])


def make_hob():
    return HCDevice(Mock(), {"name": NAME, "features": {"39": dict(BT_START_FEATURE)}})


class TestPublishAvailability:
    def test_level_change_published(self):
        broker = FakeBroker()
        hob = make_hob()
        retained = RetainedMessages(broker)
        publish_availability(hob, retained, TOPIC)

        hob.handle_message(writeonly_change())
        publish_availability(hob, retained, TOPIC)

        assert broker.published == [(BT_START_TOPIC, "available"), (BT_START_TOPIC, "writable")]

    def test_unchanged_level_not_republished(self):
        broker = FakeBroker()
        hob = make_hob()
        retained = RetainedMessages(broker)
        publish_availability(hob, retained, TOPIC)

        publish_availability(hob, retained, TOPIC)

        assert broker.published == [(BT_START_TOPIC, "available")]


SERVICES = [
    {"service": service, "version": version}
    for service, version in (("ci", 3), ("iz", 1), ("ei", 2), ("ni", 1), ("ro", 1))
]
INFO = "/iz/info"
DESCRIPTIONS = "/ro/allDescriptionChanges"


def description_answer(changes=()):
    """Return the answer to /ro/allDescriptionChanges. The hob answer does not contain uid 39."""
    data = [{"uid": 256, "parentUID": 0, "access": "READ", "available": True}]
    return {"data": data + list(changes)}


def access_change_data(uid, access):
    return {"uid": uid, "parentUID": 0, "access": access}


def access_change(uid, access):
    return hob_message("/ro/descriptionChange", [access_change_data(uid, access)])


class FakeDevice:
    """HCSocket stand-in for one websocket connection to a device.

    run_forever() delivers /ei/initialValues, so HCDevice sends its reconnect requests from
    its own thread. The device answers each GET with the msgID of the request and
    answers[resource]: a dict of message fields, or None for no answer. A GET that answers
    does not name gets empty data. After HCDevice sent /ro/allDescriptionChanges, the last
    reconnect request, and the device delivered the answers, it delivers messages.
    observe() runs after the answers and after each of the messages. first_messages arrive
    before /ei/initialValues.
    """

    def __init__(self, answers=None, messages=(), services=SERVICES, first_messages=()):
        self.answers = {
            "/ci/services": {"data": services},
            INFO: {"data": [DEVICE_INFO]},
            DESCRIPTIONS: description_answer(),
            **(answers or {}),
        }
        self.messages = messages
        self.first_messages = first_messages
        self.inbox = queue.Queue()
        self.observe = lambda: None
        self.closed = threading.Event()

    def send(self, msg):
        if msg["action"] == "GET":
            answer = self.answers.get(msg["resource"], {"data": []})
            if answer is not None:
                fields = {**msg, "action": "RESPONSE", **answer}
                self.inbox.put(json.dumps(fields))
        if msg["resource"] == DESCRIPTIONS:
            self.inbox.put(None)

    def close(self):
        self.closed.set()

    def run_forever(self, on_message, on_open, on_close, on_error):
        on_open(self)
        for raw in self.first_messages:
            on_message(self, raw)
        initial_values = {
            "sID": 1,
            "msgID": 1,
            "resource": "/ei/initialValues",
            "version": 2,
            "action": "POST",
            "data": [{"edMsgID": 100}],
        }
        on_message(self, json.dumps(initial_values))
        while (raw := self.inbox.get(timeout=5)) is not None:
            on_message(self, raw)
        self.observe()
        for raw in self.messages:
            on_message(self, raw)
            self.observe()


def run_client_connect(MockSocket, broker, connections, tmp_path, observe=None, features=None):
    """Run client_connect with a real HCDevice, one websocket connection per FakeDevice.

    Each call is one hcpy process: it reads devices.json features and seen_writable.json in
    tmp_path.
    """
    config = tmp_path / "discovery.yaml"
    config.write_text("HA_DISCOVERY_PREFIX: homeassistant\n")
    for connection in connections:
        connection.observe = observe or (lambda: None)
    MockSocket.side_effect = list(connections) + [SystemExit]
    features = copy.deepcopy(features or {"39": BT_START_FEATURE})
    device = {"host": "h", "name": NAME, "key": "k", "features": features}
    seen_writable = SeenWritable(str(tmp_path / "seen_writable.json"))
    with pytest.raises(SystemExit):
        client_connect(
            RetainedMessages(broker),
            device,
            TOPIC,
            "",
            False,
            seen_writable,
            ha_discovery=True,
            discovery_file=str(config),
        )


BT_START_ID = "bsh_common_command_startbluetoothpresencedetection"
BUTTON = f"homeassistant/button/hcpy/{NAME}_{BT_START_ID}/config"
BT_START_STATE = f"{TOPIC}/state/{BT_START_ID}"


@patch("hc2mqtt.time")
@patch("hc2mqtt.HCSocket")
@patch("hc2mqtt.hcprint")
@patch("HCDevice.HCDevice.print")
class TestClientConnectAvailability:
    """client_connect with a real HCDevice and real discovery, checked as HA sees it."""

    def test_button_available_only_while_hob_accepts_press(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        broker = FakeBroker({"homeconnect/LWT": "online"})
        seen = []

        def observe():
            seen.append(entity_available(broker.config(BUTTON), broker.retained))

        hob = FakeDevice(messages=[writeonly_change(), none_change()])
        run_client_connect(MockSocket, broker, [hob], tmp_path, observe)

        # The access is none from devices.json, then WRITEONLY, then NONE.
        assert seen == [False, True, False]

    def test_level_not_published_again_after_websocket_reconnect(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        """The features dict keeps the access of the last description change."""
        broker = FakeBroker({"homeconnect/LWT": "online"})

        connections = [FakeDevice(messages=[writeonly_change()]), FakeDevice()]
        run_client_connect(MockSocket, broker, connections, tmp_path)

        levels = [payload for topic, payload in broker.published if topic == BT_START_TOPIC]
        assert levels == ["available", "writable"]


@patch("hc2mqtt.time")
@patch("hc2mqtt.HCSocket")
@patch("hc2mqtt.hcprint")
@patch("HCDevice.HCDevice.print")
class TestReconnectRequestAnswers:
    """Availability levels and discovery of a connection wait until the device has answered
    each reconnect request of the connection."""

    @pytest.mark.parametrize(
        "services, resource",
        [
            (SERVICES, INFO),
            (SERVICES, "/ni/info"),
            (SERVICES, "/ro/allMandatoryValues"),
            (SERVICES, DESCRIPTIONS),
            ([s for s in SERVICES if s["service"] != "iz"], "/ci/authentication"),
            ([s for s in SERVICES if s["service"] != "iz"], "/ci/info"),
        ],
    )
    @patch("HCDevice.HCDevice.ANSWER_TIMEOUT", 0)
    def test_unanswered_request_holds_levels_and_discovery(
        self, _dev_print, _print, MockSocket, _time, services, resource, tmp_path
    ):
        broker = FakeBroker()
        hob = FakeDevice({resource: None}, [writeonly_change()], services)

        run_client_connect(MockSocket, broker, [hob], tmp_path)

        # Also after the timeout closes the websocket, no level and no discovery is published.
        assert hob.closed.wait(timeout=5)

        assert broker.retained[BT_START_STATE] == "False"
        assert BT_START_TOPIC not in broker.retained
        assert discovery_topics(broker.retained) == set()

    @patch("HCDevice.HCDevice.ANSWER_TIMEOUT", 0)
    def test_answer_with_other_msgid_does_not_count(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        broker = FakeBroker()
        answer = {**description_answer(), "msgID": 9999}
        hob = FakeDevice({DESCRIPTIONS: answer}, [writeonly_change()])

        run_client_connect(MockSocket, broker, [hob], tmp_path)

        assert hob.closed.wait(timeout=5)

        assert broker.retained[BT_START_STATE] == "False"
        assert BT_START_TOPIC not in broker.retained
        assert discovery_topics(broker.retained) == set()

    @pytest.mark.parametrize("resource", ["/ni/info", "/ro/allMandatoryValues", DESCRIPTIONS])
    def test_error_answer_counts(self, _dev_print, _print, MockSocket, _time, resource, tmp_path):
        """After an error answer to /ro/allDescriptionChanges, the features hold the access of
        devices.json or of an earlier connection."""
        broker = FakeBroker()

        run_client_connect(MockSocket, broker, [FakeDevice({resource: {"code": 400}})], tmp_path)

        assert BUTTON in broker.retained
        assert broker.retained[BT_START_TOPIC] == "available"

    def test_info_error_publishes_discovery_without_device_info(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        broker = FakeBroker()

        run_client_connect(MockSocket, broker, [FakeDevice({INFO: {"code": 404}})], tmp_path)

        device = broker.config(BUTTON)["device"]
        assert device["identifiers"] == [NAME]
        assert "connections" not in device
        assert "sw_version" not in device


CHILD_LOCK = "bsh_common_setting_childlock"
POWER_STATE = "bsh_common_setting_powerstate"


def child_lock(access):
    return {
        "524": {
            "name": "BSH.Common.Setting.ChildLock",
            "access": access,
            "available": "true",
            "refCID": "01",
            "refDID": "00",
        }
    }


def power_state(access):
    return {
        "539": {
            "name": "BSH.Common.Setting.PowerState",
            "access": access,
            "available": "true",
            "refCID": "03",
            "refDID": "80",
            "values": {"1": "Off", "2": "On"},
        }
    }


def connect_with_access(uid, access):
    """Return a device that gives access to uid in its /ro/allDescriptionChanges answer."""
    return FakeDevice({DESCRIPTIONS: description_answer([access_change_data(uid, access)])})


def published_components(published, feature_id):
    """Return the component of each non-empty discovery config of a feature, in order."""
    return [
        topic.split("/")[1]
        for topic, payload in published
        if topic.endswith(f"_{feature_id}/config") and payload
    ]


def retained_components(broker, feature_id):
    return [t.split("/")[1] for t in broker.retained if t.endswith(f"_{feature_id}/config")]


@patch("hc2mqtt.time")
@patch("hc2mqtt.HCSocket")
@patch("hc2mqtt.hcprint")
@patch("HCDevice.HCDevice.print")
class TestClientConnectComponents:
    """A feature that has been writable stays a control at all access values."""

    def test_component_comes_from_description_answer(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        """devices.json gives access "none", the device gives READWRITE at connect."""
        broker = FakeBroker()
        hob = connect_with_access(524, "READWRITE")

        run_client_connect(MockSocket, broker, [hob], tmp_path, features=child_lock("none"))

        assert published_components(broker.published, CHILD_LOCK) == ["switch"]

    def test_devices_json_access_counts(self, _dev_print, _print, MockSocket, _time, tmp_path):
        """The hob reports PowerState READ while it is on.

        The first message of the device changes the access in devices.json to READ.
        """
        broker = FakeBroker()
        hob = FakeDevice(first_messages=[access_change(539, "READ")])

        run_client_connect(MockSocket, broker, [hob], tmp_path, features=power_state("readWrite"))

        assert published_components(broker.published, POWER_STATE) == ["switch"]

    def test_reconnect_while_read_keeps_control(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        """The hob is off at the first connection and on at the second."""
        broker = FakeBroker()
        connections = [connect_with_access(539, "READWRITE"), connect_with_access(539, "READ")]

        run_client_connect(
            MockSocket, broker, connections, tmp_path, features=power_state("readWrite")
        )

        assert published_components(broker.published, POWER_STATE) == ["switch", "switch"]

    def test_writable_mid_session_replaces_entity(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        broker = FakeBroker()
        hob = FakeDevice(messages=[access_change(524, "READWRITE")])

        run_client_connect(MockSocket, broker, [hob], tmp_path, features=child_lock("read"))

        assert published_components(broker.published, CHILD_LOCK) == ["binary_sensor", "switch"]
        assert retained_components(broker, CHILD_LOCK) == ["switch"]

    def test_seen_writable_survives_restart(self, _dev_print, _print, MockSocket, _time, tmp_path):
        broker = FakeBroker()
        first = connect_with_access(524, "READWRITE")
        second = connect_with_access(524, "READ")
        run_client_connect(MockSocket, broker, [first], tmp_path, features=child_lock("none"))
        broker.published.clear()

        run_client_connect(MockSocket, broker, [second], tmp_path, features=child_lock("none"))

        assert published_components(broker.published, CHILD_LOCK) == ["switch"]

    def test_writeonly_in_devices_json_is_button(
        self, _dev_print, _print, MockSocket, _time, tmp_path
    ):
        """The device gives READWRITE at connect, but the devices.json access decides."""
        broker = FakeBroker()
        hob = connect_with_access(524, "READWRITE")

        run_client_connect(MockSocket, broker, [hob], tmp_path, features=child_lock("writeOnly"))

        assert published_components(broker.published, CHILD_LOCK) == ["button"]


@patch("hc2mqtt.hcprint")
class TestSeenWritable:
    def test_file_format(self, _hcprint, tmp_path):
        path = tmp_path / "seen_writable.json"
        seen_writable = SeenWritable(str(path))

        seen_writable.add("Hob", {"b", "a"})

        assert json.loads(path.read_text()) == {"Hob": ["a", "b"]}

    def test_known_names_are_not_written(self, _hcprint, tmp_path):
        path = tmp_path / "seen_writable.json"
        seen_writable = SeenWritable(str(path))
        seen_writable.add("Hob", {"a"})
        assert path.exists()
        path.unlink()

        seen_writable.add("Hob", {"a"})

        assert not path.exists()

    def test_missing_file_gives_no_names(self, _hcprint, tmp_path):
        seen_writable = SeenWritable(str(tmp_path / "seen_writable.json"))

        assert seen_writable.get("Hob") == frozenset()
        _hcprint.assert_not_called()

    @pytest.mark.parametrize("content", ["", "{", '["a"]', '{"Hob": "a"}', '{"Hob": [1]}'])
    def test_unusable_file_gives_no_names(self, _hcprint, content, tmp_path):
        path = tmp_path / "seen_writable.json"
        path.write_text(content)

        seen_writable = SeenWritable(str(path))

        assert seen_writable.get("Hob") == frozenset()
        assert "ERROR cannot read" in _hcprint.call_args.args[0]

    def test_unreadable_file_gives_no_names(self, _hcprint, tmp_path):
        seen_writable = SeenWritable(str(tmp_path))

        assert seen_writable.get("Hob") == frozenset()
        assert "ERROR cannot read" in _hcprint.call_args.args[0]

    def test_write_failure_keeps_names_in_memory(self, _hcprint, tmp_path):
        seen_writable = SeenWritable(str(tmp_path / "missing" / "seen_writable.json"))

        seen_writable.add("Hob", {"a"})

        assert seen_writable.get("Hob") == frozenset({"a"})
        assert "ERROR cannot write" in _hcprint.call_args.args[0]
