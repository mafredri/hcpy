import json
import threading
from contextlib import ExitStack
from unittest.mock import Mock, patch

import pytest

from hc2mqtt import RetainedMessages, client_connect, handle_device_message, hc2mqtt
from tests.fake_mqtt import FakeBroker


def make_device(state=None):
    """Build a mock device with a .state dict."""
    device = Mock()
    device.state = state if state is not None else {}
    return device


def make_client():
    """Build a mock MQTT client."""
    return Mock()


def make_retained(client, payloads=None):
    """Build a RetainedMessages whose state dict holds payloads, as {topic: payload}."""
    retained = RetainedMessages(client)
    retained.state.update(payloads or {})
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
        assert retained.state == {}

    def test_empty_message(self, _hcprint):
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)
        handle_device_message({}, device, retained, TOPIC, NAME)
        client.publish.assert_not_called()
        assert retained.state == {}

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
        assert retained.state == {}

    def test_none_for_existing_key_published(self, _hcprint):
        """An existing key set to None is a real change and gets published."""
        client = make_client()
        device = make_device({"BSH.Common.Status.DoorState": "Closed"})
        retained = make_retained(client, {DOOR_TOPIC: "Closed"})

        handle_device_message({"BSH.Common.Status.DoorState": None}, device, retained, TOPIC, NAME)

        assert client.publish.call_count == 1
        payloads = published_payloads(client)
        assert payloads[f"{TOPIC}/state/bsh_common_status_doorstate"] == "None"
        assert retained.state[DOOR_TOPIC] == "None"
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
        assert retained.state == {}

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

        def run_forever(on_message, on_open, on_close):
            for msg in messages:
                on_message(msg)

        dev.run_forever = run_forever
        return dev

    def test_regular_state_does_not_trigger(
        self, _print, mock_discovery, MockDevice, MockSocket, _time
    ):
        """Sensor state arrives before /ci/info or /iz/info. Discovery must wait."""
        client = make_client()
        MockDevice.return_value = self._make_device(
            [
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
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert client.publish.call_count >= 1  # State was published.
        mock_discovery.assert_not_called()

    def test_fires_on_device_info(self, _print, mock_discovery, MockDevice, MockSocket, _time):
        MockDevice.return_value = self._make_device(
            [
                {"mac": "AA-BB-CC-DD-EE-FF", "swVersion": "1.0.0"},
            ]
        )
        MockSocket.side_effect = [Mock(), SystemExit]

        with pytest.raises(SystemExit):
            client_connect(
                RetainedMessages(make_client()),
                self.DEVICE,
                TOPIC,
                "",
                False,
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert mock_discovery.call_count == 1

    def test_not_fired_when_disabled(self, _print, mock_discovery, MockDevice, MockSocket, _time):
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
                ha_discovery=False,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert client.publish.call_count >= 1  # State was published.
        mock_discovery.assert_not_called()

    def test_fires_once_per_connection(
        self, _print, mock_discovery, MockDevice, MockSocket, _time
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
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert client.publish.call_count >= 2  # Both messages were processed.
        assert mock_discovery.call_count == 1

    def test_refires_after_reconnect(self, _print, mock_discovery, MockDevice, MockSocket, _time):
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
                ha_discovery=True,
                discovery_file="d",
                events_as_sensors=False,
            )

        assert mock_discovery.call_count == 2


@patch("hc2mqtt.hcprint")
class TestReconnectSync:
    """When the WebSocket drops and reconnects, retained.clear(retained.state) runs
    in the while True loop. Everything must republish even if values haven't
    changed, because the broker may have lost retained messages or HA may have
    restarted."""

    def test_clear_forces_full_republish(self, _hcprint):
        """Simulates the reconnect lifecycle: publish -> clear -> same values
        arrive -> all keys republish."""
        client = make_client()
        device = make_device()
        retained = RetainedMessages(client)

        state = {
            "BSH.Common.Status.DoorState": "Closed",
            "BSH.Common.Setting.PowerState": "On",
            "BSH.Common.Status.OperationState": "Ready",
        }
        handle_device_message(state, device, retained, TOPIC, NAME)
        assert client.publish.call_count == 3
        client.reset_mock()

        # WebSocket drops, while loop creates new HCDevice and clears the state payloads.
        retained.clear(retained.state)
        device.state.clear()

        # Same values arrive from /ro/allMandatoryValues on the new connection.
        handle_device_message(state, device, retained, TOPIC, NAME)
        assert client.publish.call_count == 3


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
        assert retained.state[DOOR_TOPIC] == "None"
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
    """Run hc2mqtt with a FakeBroker as the paho client and one scripted device.

    Patch Thread, so that the test runs the device thread and the republish threads.
    """

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.broker = FakeBroker()
        # Stand-in for the shutdown Event of hc2mqtt. wait() returns at once.
        self.shutdown = Mock()
        self.shutdown.is_set.return_value = False
        self.started = []
        self.MockDevice = None

    def record_thread(self, target, args=(), daemon=None):
        thread = Mock()
        thread.target = target
        thread.args = args
        thread.start.side_effect = lambda: self.started.append(thread)
        return thread

    def run(self, *connections, ha_discovery=False):
        """Run client_connect for the device, with one websocket connection per script.

        Each script runs while its connection is open. It gets a function that delivers
        one device message. client_connect catches exceptions, so run() raises the first
        exception of a script again.
        """
        devices_file = self.tmp_path / "devices.json"
        devices_file.write_text(json.dumps([DEVICE]))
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
        hc2mqtt.main(args, standalone_mode=False)
        (device_thread,) = self.started
        self.started.clear()

        def make_device(script, last):
            device = Mock()
            device.state = {}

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
        self.MockDevice.side_effect = [
            make_device(script, i == len(connections) - 1) for i, script in enumerate(connections)
        ]
        device_thread.target(*device_thread.args)
        if errors:
            raise errors[0]

    def mqtt_connect(self, run=True):
        """Connect MQTT and return the threads that on_connect starts. Run them if run."""
        self.broker.reconnect()
        threads, self.started = self.started, []
        if run:
            for thread in threads:
                thread.target(*thread.args)
        return threads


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

    def test_device_lwt_while_mqtt_down_published_on_connect(self, hcpy):
        hcpy.broker.connected = False

        hcpy.run(lambda send: hcpy.mqtt_connect())

        assert hcpy.broker.retained[LWT_TOPIC] == "online"

    def test_broker_that_lost_retained_messages_gets_them_on_connect(self, hcpy):
        before = {}

        def connection(send):
            send(DEVICE_INFO)
            send({"BSH.Common.Status.DoorState": "Closed"})
            send({"BSH.Common.Event.ProgramFinished": "Present"})
            before.update(hcpy.broker.retained)
            # The broker restarts without persistence.
            hcpy.broker.connected = False
            hcpy.broker.retained.clear()
            hcpy.mqtt_connect()

        hcpy.run(connection, ha_discovery=True)

        assert {LWT_TOPIC, DOOR_TOPIC, EVENT_TOPIC} | DISCOVERY_TOPICS <= set(before)
        del before[EVENT_TOPIC]
        assert hcpy.broker.retained == {**before, "homeconnect/LWT": "online"}

    def test_discovery_of_previous_websocket_connection_not_published(self, hcpy):
        def first(send):
            send(DEVICE_INFO)
            assert discovery_topics(hcpy.broker.retained) == DISCOVERY_TOPICS

        def second(send):
            # Device info of this connection did not arrive yet.
            hcpy.broker.connected = False
            hcpy.broker.retained.clear()
            hcpy.mqtt_connect()

        hcpy.run(first, second, ha_discovery=True)

        assert hcpy.broker.retained[LWT_TOPIC] == "online"
        assert discovery_topics(hcpy.broker.retained) == set()

    def test_republish_racing_new_value_leaves_newest_on_broker(self, hcpy):
        """A republish stores no old value on the broker after a newer one.

        The republish starts to publish Closed. Then the device thread delivers Open. The
        republish continues only after the device thread waits for the lock, or after
        it published Open if there is no lock.
        """
        progressed = threading.Event()
        republish_publishes_door = threading.Event()
        resume_republish = threading.Event()

        class SignalingLock:
            """Lock that sets progressed when a thread must wait for it."""

            def __init__(self):
                self.lock = threading.Lock()

            def __enter__(self):
                if not self.lock.acquire(blocking=False):
                    progressed.set()
                    self.lock.acquire()

            def __exit__(self, *exc):
                self.lock.release()

        def connection(send):
            send({"BSH.Common.Status.DoorState": "Closed"})
            (republish,) = hcpy.mqtt_connect(run=False)
            republish_thread = threading.Thread(target=republish.target, args=republish.args)
            broker_publish = hcpy.broker.publish

            def publish(topic, payload=None, qos=0, retain=False):
                if threading.current_thread() is republish_thread and topic == DOOR_TOPIC:
                    republish_publishes_door.set()
                    resume_republish.wait()
                broker_publish(topic, payload, qos, retain)

            def device():
                send({"BSH.Common.Status.DoorState": "Open"})
                progressed.set()

            hcpy.broker.publish = publish
            republish_thread.start()
            assert republish_publishes_door.wait(timeout=5)
            device_thread = threading.Thread(target=device)
            device_thread.start()
            assert progressed.wait(timeout=5)
            resume_republish.set()
            republish_thread.join()
            device_thread.join()

        with patch("hc2mqtt.Lock", SignalingLock):
            hcpy.run(connection)

        door = [payload for topic, payload in hcpy.broker.published if topic == DOOR_TOPIC]
        assert door == ["Closed", "Closed", "Open"]
        assert hcpy.broker.retained[DOOR_TOPIC] == "Open"
