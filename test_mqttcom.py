# -*- coding: utf-8 -*-
"""Unit tests for MQTTComm class with mocked MQTT server responses."""

import json
import sys
import types
import unittest
from unittest.mock import MagicMock, patch, call

# ---------------------------------------------------------------------------
# Provide a minimal paho.mqtt stub so mqttcom can be imported without a real
# paho installation (the actual Client is always replaced by a MagicMock in
# every test anyway).
# ---------------------------------------------------------------------------
def _ensure_paho_stub():
    if "paho" not in sys.modules:
        paho = types.ModuleType("paho")
        paho_mqtt = types.ModuleType("paho.mqtt")
        paho_mqtt_client = types.ModuleType("paho.mqtt.client")
        paho_mqtt_client.Client = MagicMock
        paho.mqtt = paho_mqtt
        paho_mqtt.client = paho_mqtt_client
        sys.modules["paho"] = paho
        sys.modules["paho.mqtt"] = paho_mqtt
        sys.modules["paho.mqtt.client"] = paho_mqtt_client

_ensure_paho_stub()


class FakeMQTTMessage:
    """Simulates a paho.mqtt.client.MQTTMessage."""

    def __init__(self, topic: str, payload: str, timestamp: float = 1000.0):
        self.topic = topic
        self.payload = payload.encode("utf-8")
        self.timestamp = timestamp


class TestMQTTCommInit(unittest.TestCase):
    """Tests for __init__ and configure_waterstats."""

    @patch("mqttcom.mqtt.Client")
    def test_init_no_autoconnect(self, MockClient):
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        MockClient.return_value.connect.assert_not_called()
        self.assertEqual(comm.server_address, "localhost")
        self.assertEqual(comm.version, "1.0.0")

    @patch("mqttcom.mqtt.Client")
    def test_init_autoconnect(self, MockClient):
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=True)
        MockClient.return_value.connect.assert_called_once_with("localhost", 1883, 60)

    @patch("mqttcom.mqtt.Client")
    def test_configure_waterstats(self, MockClient):
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.configure_waterstats(
            "home/water/output",
            "tasmota/watermeter/SENSOR",
            "tasmota/watermeter/WATERLITER",
        )
        self.assertEqual(comm.water_output_topic, "home/water/output")
        self.assertEqual(comm.waterhub, "watermeter")
        self.assertIn("tasmota/watermeter/SENSOR", comm.watersensor_topics)
        self.assertIn("tasmota/watermeter/WATERLITER", comm.watersensor_topics)


class TestMQTTCommConnect(unittest.TestCase):
    """Tests for the connect() method."""

    @patch("mqttcom.mqtt.Client")
    def test_connect_calls_broker(self, MockClient):
        """connect() should initiate the TCP connection but NOT subscribe directly —
        subscriptions are handled solely by on_connect."""
        import mqttcom
        mock_instance = MockClient.return_value
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.configure_waterstats(
            "home/water/output",
            "tasmota/watermeter/SENSOR",
            "tasmota/watermeter/WATERLITER",
        )
        comm.connect()

        mock_instance.connect.assert_called_once_with("localhost", 1883, 60)
        mock_instance.subscribe.assert_not_called()

    @patch("mqttcom.mqtt.Client")
    def test_connect_sets_callbacks(self, MockClient):
        import mqttcom
        mock_instance = MockClient.return_value
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.connect()

        self.assertEqual(mock_instance.on_connect, comm.on_connect)
        self.assertEqual(mock_instance.on_message, comm.on_message)
        self.assertEqual(mock_instance.on_disconnect, comm.on_disconnect)


class TestOnMessageLWT(unittest.TestCase):
    """Tests for LWT (Last Will and Testament) messages."""

    def _make_comm(self):
        with patch("mqttcom.mqtt.Client"):
            import mqttcom
            comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
            comm.configure_waterstats(
                "home/water/output",
                "tasmota/watermeter/SENSOR",
                "tasmota/watermeter/WATERLITER",
            )
            return comm

    def test_lwt_online_increments_count(self):
        comm = self._make_comm()
        msg = FakeMQTTMessage("tasmota/watermeter/LWT", "Online")
        comm.on_message(None, None, msg)
        self.assertEqual(comm.online_count, 1)

    def test_lwt_offline_decrements_count(self):
        comm = self._make_comm()
        comm.online_count = 1
        msg = FakeMQTTMessage("tasmota/watermeter/LWT", "Offline")
        comm.on_message(None, None, msg)
        self.assertEqual(comm.online_count, 0)

    def test_lwt_multiple_online_offline(self):
        comm = self._make_comm()
        for _ in range(3):
            comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/LWT", "Online"))
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/LWT", "Offline"))
        self.assertEqual(comm.online_count, 2)


class TestOnMessageSensor(unittest.TestCase):
    """Tests for SENSOR topic messages (COUNTER data)."""

    def _make_comm(self):
        with patch("mqttcom.mqtt.Client"):
            import mqttcom
            comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
            comm.configure_waterstats(
                "home/water/output",
                "tasmota/watermeter/SENSOR",
                "tasmota/watermeter/WATERLITER",
            )
            return comm

    def test_sensor_counter_message_no_exception(self):
        comm = self._make_comm()
        payload = json.dumps({"COUNTER": {"C1": 1234, "C2": 5678}})
        msg = FakeMQTTMessage("tasmota/watermeter/SENSOR", payload)
        # Should process without raising
        comm.on_message(None, None, msg)

    def test_sensor_empty_payload_ignored(self):
        comm = self._make_comm()
        msg = FakeMQTTMessage("tasmota/watermeter/SENSOR", "{}")
        comm.on_message(None, None, msg)  # no exception expected

    def test_sensor_short_payload_ignored(self):
        comm = self._make_comm()
        msg = FakeMQTTMessage("tasmota/watermeter/SENSOR", "")
        comm.on_message(None, None, msg)


class TestOnMessageWaterLiter(unittest.TestCase):
    """Tests for WATERLITER messages and WATERSPEED1 publishing."""

    def _make_comm(self):
        with patch("mqttcom.mqtt.Client"):
            import mqttcom
            comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
            comm.configure_waterstats(
                "home/water/output",
                "tasmota/watermeter/SENSOR",
                "tasmota/watermeter/WATERLITER",
            )
            return comm

    def test_first_waterliter_stores_value(self):
        comm = self._make_comm()
        msg = FakeMQTTMessage("tasmota/watermeter/WATERLITER", "100.5", timestamp=1000.0)
        comm.on_message(None, None, msg)
        self.assertAlmostEqual(comm.lastValues["WATERLITER"], 100.5)

    def test_waterspeed_published_on_second_message(self):
        comm = self._make_comm()
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "100.0", timestamp=1000.0))
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "101.0", timestamp=1060.0))

        # delta = 1.0 liter over 60 seconds → 1.0/60*60 = 1.0 l/min
        comm.client.publish.assert_called_with(
            "home/water/output/WATERSPEED1", "1.0"
        )

    def test_waterspeed_zero_when_no_flow(self):
        comm = self._make_comm()
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "100.0", timestamp=1000.0))
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "100.0", timestamp=1060.0))

        # Same value → wldelta = 0 → publish 0.0
        comm.client.publish.assert_called_with("home/water/output/WATERSPEED1", "0.0")

    def test_waterspeed_calculation_accuracy(self):
        comm = self._make_comm()
        # 3 liters over 30 seconds → 6.0 l/min
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "200.0", timestamp=1000.0))
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "203.0", timestamp=1030.0))

        comm.client.publish.assert_called_with("home/water/output/WATERSPEED1", "6.0")

    def test_invalid_payload_ignored(self):
        comm = self._make_comm()
        msg = FakeMQTTMessage("tasmota/watermeter/WATERLITER", "not-a-number", timestamp=1000.0)
        comm.on_message(None, None, msg)
        self.assertNotIn("WATERLITER", comm.lastValues)

    def test_wrong_hub_ignored(self):
        """Messages from a different hub should not be processed."""
        comm = self._make_comm()
        msg = FakeMQTTMessage("tasmota/other_device/WATERLITER", "100.0", timestamp=1000.0)
        comm.on_message(None, None, msg)
        self.assertNotIn("WATERLITER", comm.lastValues)

    def test_timestamps_updated_on_each_message(self):
        comm = self._make_comm()
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "100.0", timestamp=1111.0))
        comm.on_message(None, None, FakeMQTTMessage("tasmota/watermeter/WATERLITER", "101.0", timestamp=2222.0))
        self.assertAlmostEqual(comm.lastTimeStamps["WATERLITER"], 2222.0)


class TestOnConnectDisconnect(unittest.TestCase):
    """Tests for on_connect and on_disconnect callbacks."""

    @patch("syslog.syslog")
    @patch("mqttcom.mqtt.Client")
    def test_on_connect_does_not_raise(self, MockClient, mock_syslog):
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.on_connect(None, None, None, 0)  # rc=0 means success

    @patch("syslog.syslog")
    @patch("mqttcom.mqtt.Client")
    def test_on_disconnect_does_not_raise(self, MockClient, mock_syslog):
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.on_disconnect(None, None, None)

    @patch("syslog.syslog")
    @patch("mqttcom.mqtt.Client")
    def test_on_connect_resubscribes_topics(self, MockClient, mock_syslog):
        """After a reconnect paho fires on_connect again — topics must be re-subscribed."""
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.configure_waterstats(
            "home/water/output",
            "tasmota/watermeter/SENSOR",
            "tasmota/watermeter/WATERLITER",
        )
        comm.client.reset_mock()

        # Simulate paho firing on_connect after a reconnect
        comm.on_connect(comm.client, None, None, 0)

        comm.client.subscribe.assert_any_call("tasmota/watermeter/SENSOR")
        comm.client.subscribe.assert_any_call("tasmota/watermeter/WATERLITER")

    @patch("syslog.syslog")
    @patch("mqttcom.mqtt.Client")
    def test_on_connect_no_topics_configured_does_not_raise(self, MockClient, mock_syslog):
        """on_connect must not crash when called before configure_waterstats."""
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        # watersensor_topics is None here
        comm.on_connect(comm.client, None, None, 0)  # should not raise

    @patch("syslog.syslog")
    @patch("mqttcom.mqtt.Client")
    def test_messages_processed_after_reconnect(self, MockClient, mock_syslog):
        """After a disconnect/reconnect cycle, incoming messages should still be
        processed correctly (state is preserved, waterspeed is publishable)."""
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.configure_waterstats(
            "home/water/output",
            "tasmota/watermeter/SENSOR",
            "tasmota/watermeter/WATERLITER",
        )

        # Normal message before outage
        comm.on_message(None, None, FakeMQTTMessage(
            "tasmota/watermeter/WATERLITER", "100.0", timestamp=1000.0))

        # Broker goes away — paho fires on_disconnect
        comm.on_disconnect(comm.client, None, None)

        # Broker comes back — paho fires on_connect and re-subscribes
        comm.client.reset_mock()
        comm.on_connect(comm.client, None, None, 0)
        comm.client.subscribe.assert_any_call("tasmota/watermeter/WATERLITER")

        # Message arrives after reconnect — speed should still be calculated
        comm.on_message(None, None, FakeMQTTMessage(
            "tasmota/watermeter/WATERLITER", "101.0", timestamp=1060.0))

        # 1 liter over 60 s → 1.0 l/min
        comm.client.publish.assert_called_with("home/water/output/WATERSPEED1", "1.0")

    @patch("syslog.syslog")
    @patch("mqttcom.mqtt.Client")
    def test_stale_timestamp_after_reconnect(self, MockClient, mock_syslog):
        """When the broker was down for a long time the first post-reconnect delta
        will be huge, resulting in a near-zero speed — verify no crash and 0 published."""
        import mqttcom
        comm = mqttcom.MQTTComm("localhost", "1.0.0", auto_connect=False)
        comm.configure_waterstats(
            "home/water/output",
            "tasmota/watermeter/SENSOR",
            "tasmota/watermeter/WATERLITER",
        )

        comm.on_message(None, None, FakeMQTTMessage(
            "tasmota/watermeter/WATERLITER", "100.0", timestamp=1000.0))

        # Simulate a long outage: next message arrives 3600 s later
        # with the same reading (no water flowed during outage)
        comm.on_connect(comm.client, None, None, 0)
        comm.on_message(None, None, FakeMQTTMessage(
            "tasmota/watermeter/WATERLITER", "100.0", timestamp=4600.0))

        # wldelta == 0 → publish 0.0, no ZeroDivisionError
        comm.client.publish.assert_called_with("home/water/output/WATERSPEED1", "0.0")


if __name__ == "__main__":
    unittest.main()

