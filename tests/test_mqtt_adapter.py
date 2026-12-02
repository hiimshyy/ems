from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.mqtt_adapter import MQTTConfig, MQTTIngress
from ems_ai.storage import SQLiteLedger


class FakeClient:
    def __init__(self, callback_api_version, **kwargs):
        self.constructor_kwargs = kwargs
        self.acked = []
        self.subscribed = []
        self.disconnected = False

    def subscribe(self, topic, qos):
        self.subscribed.append((topic, qos))
        return (0, 5)

    def ack(self, mid, qos):
        self.acked.append((mid, qos))
        return 0

    def disconnect(self):
        self.disconnected = True

    def connect(self, host, port, keepalive):
        return 0

    def loop_forever(self):
        return 0


FAKE_MQTT = SimpleNamespace(
    CallbackAPIVersion=SimpleNamespace(VERSION2=2),
    MQTT_ERR_SUCCESS=0,
    MQTTv311=4,
    Client=FakeClient,
)


class MQTTAdapterTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.ledger = SQLiteLedger(Path(self.directory.name) / "messages.sqlite")
        self.ingress = MQTTIngress(
            MQTTConfig(host="broker", port=1883, topics=("ems/electric/#", "ems/water/#"),
                       client_id="jetson-1", qos=1, tls=False, protocol="3.1.1",
                       max_payload_bytes=1024, max_raw_records=2,
                       max_total_raw_payload_bytes=2048),
            self.ledger,
            mqtt_module=FAKE_MQTT,
        )

    def tearDown(self):
        self.directory.cleanup()

    def test_subscribe_and_ack_after_raw_persistence(self):
        self.ingress._on_connect(self.ingress.client, None, None, 0, None)
        self.assertEqual(self.ingress.client.subscribed, [("ems/electric/#", 1), ("ems/water/#", 1)])
        message = SimpleNamespace(payload=b'{"value":3}', topic="ems/m1", qos=1,
                                  retain=False, dup=True, mid=17)
        self.ingress._on_message(self.ingress.client, None, message)
        records = list(self.ledger.iter_raw())
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].payload, message.payload)
        self.assertEqual(records[0].topic, "ems/m1")
        self.assertIs(records[0].dup, True)
        self.assertEqual(self.ingress.client.acked, [(17, 1)])

    def test_password_is_not_exposed_by_configuration_repr(self):
        config = MQTTConfig(
            host="broker", port=1883, topics=("ems/#",), client_id="test",
            qos=1, tls=False, protocol="3.1.1", max_payload_bytes=1024,
            max_raw_records=2, max_total_raw_payload_bytes=2048,
            username="user", password="secret-for-test",
        )
        self.assertNotIn("secret-for-test", repr(config))

    def test_failed_storage_does_not_ack(self):
        self.ledger.append_raw = lambda *args, **kwargs: (_ for _ in ()).throw(OSError("disk"))
        message = SimpleNamespace(payload=b"x", topic="ems/m1", qos=1,
                                  retain=False, mid=18)
        self.ingress._on_message(self.ingress.client, None, message)
        self.assertEqual(self.ingress.client.acked, [])
        self.assertTrue(self.ingress.client.disconnected)
        with self.assertRaises(RuntimeError):
            self.ingress.run_forever()

    def test_oversized_payload_disconnects_without_storage_or_ack(self):
        message = SimpleNamespace(payload=b"x" * 1025, topic="ems/m1", qos=1,
                                  retain=False, mid=19)
        self.ingress._on_message(self.ingress.client, None, message)
        self.assertEqual(self.ledger.raw_count(), 0)
        self.assertEqual(self.ingress.client.acked, [])
        self.assertTrue(self.ingress.client.disconnected)
        self.assertIn("1025 bytes", str(self.ingress.last_error))

    def test_payload_at_limit_is_persisted(self):
        message = SimpleNamespace(payload=b"x" * 1024, topic="ems/m1", qos=1,
                                  retain=False, mid=20)
        self.ingress._on_message(self.ingress.client, None, message)
        self.assertEqual(self.ledger.raw_count(), 1)
        self.assertEqual(self.ingress.client.acked, [(20, 1)])

    def test_l0_capacity_stops_capture_before_ack(self):
        for mid in (21, 22, 23):
            message = SimpleNamespace(payload=b"x", topic="ems/m1", qos=1,
                                      retain=False, mid=mid)
            self.ingress._on_message(self.ingress.client, None, message)
        self.assertEqual(self.ledger.raw_count(), 2)
        self.assertEqual(self.ingress.client.acked, [(21, 1), (22, 1)])
        self.assertTrue(self.ingress.client.disconnected)
        self.assertIn("max_raw_records", str(self.ingress.last_error))

    def test_suback_rejection_stops_ingress(self):
        self.ingress._on_subscribe(self.ingress.client, None, 5, [128], None)
        self.assertTrue(self.ingress.client.disconnected)
        with self.assertRaises(RuntimeError):
            self.ingress.run_forever()

    def test_invalid_password_pair_is_rejected(self):
        with self.assertRaises(ValueError):
            MQTTConfig(host="broker", port=1883, topics=("ems/+",), client_id="id",
                       qos=1, tls=False, protocol="3.1.1", max_payload_bytes=1024,
                       max_raw_records=2, max_total_raw_payload_bytes=2048,
                       password="secret")

    def test_overlapping_topic_filters_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "overlapping"):
            MQTTConfig(
                host="broker", port=1883,
                topics=("iwoclouddat/DAT/INVT_COMMON_0000/#", "iwoclouddat/DAT/+/#"),
                client_id="probe", qos=0, tls=False, protocol="3.1.1",
                max_payload_bytes=1024, max_raw_records=2,
                max_total_raw_payload_bytes=2048,
            )

    def test_payload_limit_must_be_explicit_positive_integer(self):
        with self.assertRaisesRegex(ValueError, "max_payload_bytes"):
            MQTTConfig(host="broker", port=1883, topics=("ems/+",), client_id="id",
                       qos=1, tls=False, protocol="3.1.1", max_payload_bytes=0,
                       max_raw_records=2, max_total_raw_payload_bytes=2048)
        with self.assertRaisesRegex(ValueError, "max_raw_records"):
            MQTTConfig(host="broker", port=1883, topics=("ems/+",), client_id="id",
                       qos=1, tls=False, protocol="3.1.1", max_payload_bytes=1024,
                       max_raw_records=0, max_total_raw_payload_bytes=2048)


if __name__ == "__main__":
    unittest.main()
