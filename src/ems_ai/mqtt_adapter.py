"""MQTT ingress adapter: persist exact gateway messages before acknowledging them.

Broker, topic, authentication, and TLS settings are supplied by deployment.
Payload parsing is deliberately separate because the gateway schema is pending.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Any

from .storage import RawRecord, SQLiteLedger


def _filters_overlap(first: str, second: str) -> bool:
    """Detect whether two valid MQTT filters can match the same topic."""

    left, right = first.split("/"), second.split("/")
    index = 0
    while True:
        if index < len(left) and left[index] == "#":
            return True
        if index < len(right) and right[index] == "#":
            return True
        if index == len(left) or index == len(right):
            return index == len(left) == len(right)
        if left[index] != "+" and right[index] != "+" and left[index] != right[index]:
            return False
        index += 1


@dataclass(frozen=True)
class MQTTConfig:
    host: str
    port: int
    topics: tuple[str, ...]
    client_id: str
    qos: int
    tls: bool
    protocol: str
    max_payload_bytes: int
    max_raw_records: int
    max_total_raw_payload_bytes: int
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    ca_certs: str | None = None

    def __post_init__(self) -> None:
        if not self.host or not self.client_id:
            raise ValueError("host and client_id are required")
        if not isinstance(self.topics, tuple) or not self.topics:
            raise ValueError("at least one MQTT topic filter is required")
        if any(not isinstance(topic, str) or not topic or topic.strip() != topic for topic in self.topics):
            raise ValueError("topic filters must be nonempty, trimmed strings")
        if len(self.topics) != len(set(self.topics)):
            raise ValueError("duplicate MQTT topic filter")
        for topic in self.topics:
            levels = topic.split("/")
            if any(("#" in level and (level != "#" or index != len(levels) - 1))
                   or ("+" in level and level != "+") for index, level in enumerate(levels)):
                raise ValueError(f"invalid MQTT topic filter: {topic!r}")
        for index, first in enumerate(self.topics):
            for second in self.topics[index + 1:]:
                if _filters_overlap(first, second):
                    raise ValueError("overlapping MQTT topic filters could duplicate deliveries")
        if not 1 <= self.port <= 65535:
            raise ValueError("port must be between 1 and 65535")
        if self.qos not in (0, 1, 2):
            raise ValueError("qos must be 0, 1, or 2")
        if self.protocol != "3.1.1":
            raise ValueError("PoC ingress currently supports MQTT 3.1.1 only")
        for name in ("max_payload_bytes", "max_raw_records", "max_total_raw_payload_bytes"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.ca_certs and not self.tls:
            raise ValueError("ca_certs requires tls=True")
        if self.password is not None and self.username is None:
            raise ValueError("password requires username")


class MQTTIngress:
    """Store each MQTT delivery in L0 and acknowledge only after durable write.

    An optional callback can start downstream processing once a record is stored.
    Processing failures never delete L0; replay from the ledger is possible.
    """

    def __init__(
        self,
        config: MQTTConfig,
        ledger: SQLiteLedger,
        on_stored: Callable[[RawRecord], None] | None = None,
        *,
        mqtt_module: Any = None,
    ) -> None:
        if mqtt_module is None:
            try:
                import paho.mqtt.client as mqtt_module
            except ImportError as exc:
                raise RuntimeError("Install the MQTT extra: pip install '.[mqtt]'") from exc
        self.config = config
        self.ledger = ledger
        self.on_stored = on_stored
        self.last_error: Exception | None = None
        self._mqtt = mqtt_module
        self.client = mqtt_module.Client(
            mqtt_module.CallbackAPIVersion.VERSION2,
            client_id=config.client_id,
            clean_session=False,
            manual_ack=True,
            protocol=mqtt_module.MQTTv311,
        )
        if config.username is not None:
            self.client.username_pw_set(config.username, config.password)
        if config.tls:
            self.client.tls_set(ca_certs=config.ca_certs)
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message

    def _on_connect(self, client: Any, userdata: Any, flags: Any,
                    reason_code: Any, properties: Any) -> None:
        if reason_code != 0:
            self.last_error = RuntimeError(f"MQTT connection refused: {reason_code}")
            client.disconnect()
            return
        for topic in self.config.topics:
            result, _mid = client.subscribe(topic, qos=self.config.qos)
            if result != self._mqtt.MQTT_ERR_SUCCESS:
                self.last_error = RuntimeError(f"MQTT subscribe failed: {result}")
                client.disconnect()
                return

    def _on_subscribe(self, client: Any, userdata: Any, mid: int,
                      reason_codes: Any, properties: Any) -> None:
        if not reason_codes or any(
            int(getattr(code, "value", code)) >= 128 for code in reason_codes
        ):
            self.last_error = RuntimeError(f"MQTT subscription rejected: mid={mid}")
            client.disconnect()

    def _on_message(self, client: Any, userdata: Any, message: Any) -> None:
        if len(message.payload) > self.config.max_payload_bytes:
            self.last_error = ValueError(
                f"MQTT payload is {len(message.payload)} bytes; configured maximum is "
                f"{self.config.max_payload_bytes} bytes"
            )
            client.disconnect()
            return
        try:
            duplicate_flag = getattr(message, "dup", None)
            outcome = self.ledger.append_raw(
                message.payload,
                topic=message.topic,
                qos=message.qos,
                retained=message.retain,
                dup=bool(duplicate_flag) if duplicate_flag is not None else None,
                max_raw_records=self.config.max_raw_records,
                max_total_raw_payload_bytes=self.config.max_total_raw_payload_bytes,
            )
        except Exception as exc:
            self.last_error = exc
            client.disconnect()
            return
        if message.qos > 0:
            result = client.ack(message.mid, message.qos)
            if result != self._mqtt.MQTT_ERR_SUCCESS:
                self.last_error = RuntimeError(f"MQTT ack failed: {result}")
                client.disconnect()
                return
        if self.on_stored is not None:
            record = self.ledger.get_raw(outcome.identifier)
            assert record is not None
            try:
                self.on_stored(record)
            except Exception as exc:
                self.last_error = exc
                # L0 is durable. A replay worker can process this record later.
                client.disconnect()

    def run_forever(self) -> None:
        self.client.connect(self.config.host, self.config.port, keepalive=60)
        self.client.loop_forever()
        if self.last_error is not None:
            raise RuntimeError("MQTT ingress stopped after an error") from self.last_error
        raise RuntimeError("MQTT ingress stopped unexpectedly")
