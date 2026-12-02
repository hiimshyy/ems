"""Bounded MQTT 3.1.1 connection/subscription probe.

Uses a clean session, prints payload structure only, and is not the production
MQTT adapter. Password is prompted interactively and never displayed/stored.
"""

from __future__ import annotations

import argparse
from getpass import getpass
import json
import time
import socket
import struct


RETURN_CODES = {
    0: "accepted",
    1: "unacceptable_protocol_version",
    2: "identifier_rejected",
    3: "server_unavailable",
    4: "bad_username_or_password",
    5: "not_authorized",
}


def _mqtt_string(value: str) -> bytes:
    encoded = value.encode("utf-8")
    if len(encoded) > 65535:
        raise ValueError("MQTT string exceeds 65535 bytes")
    return struct.pack("!H", len(encoded)) + encoded


def _remaining_length(length: int) -> bytes:
    if length > 268435455:
        raise ValueError("MQTT packet too large")
    output = bytearray()
    while True:
        digit = length % 128
        length //= 128
        output.append(digit | (0x80 if length else 0))
        if not length:
            return bytes(output)


def connect_packet(client_id: str, username: str, password: str) -> bytes:
    if not client_id or not username:
        raise ValueError("client ID and username are required")
    # Username + password present, clean session, MQTT 3.1.1, keepalive 15 s.
    body = (b"\x00\x04MQTT\x04\xc2\x00\x0f"
            + _mqtt_string(client_id)
            + _mqtt_string(username)
            + _mqtt_string(password))
    return b"\x10" + _remaining_length(len(body)) + body


def read_exact(sock: socket.socket, size: int) -> bytes:
    chunks = []
    while size:
        chunk = sock.recv(size)
        if not chunk:
            raise ConnectionError("broker closed connection before CONNACK")
        chunks.append(chunk)
        size -= len(chunk)
    return b"".join(chunks)


def read_packet(sock: socket.socket, max_packet_bytes: int = 1_048_576) -> tuple[int, bytes]:
    first = read_exact(sock, 1)[0]
    multiplier = 1
    remaining = 0
    for _ in range(4):
        digit = read_exact(sock, 1)[0]
        remaining += (digit & 0x7F) * multiplier
        if not digit & 0x80:
            break
        multiplier *= 128
    else:
        raise ValueError("malformed MQTT remaining length")
    if remaining > max_packet_bytes:
        raise ValueError("broker packet exceeds probe limit")
    return first >> 4, read_exact(sock, remaining)


def _json_shape_value(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return {"root_type": "object",
                "fields": {key: type(item).__name__ for key, item in value.items()}}
    if isinstance(value, list):
        return {"root_type": "array", "items": len(value)}
    return {"root_type": type(value).__name__}


def _strip_json_trailing_commas(payload: bytes) -> bytes:
    """Remove commas before closing braces/brackets outside JSON strings."""
    output = bytearray()
    in_string = False
    escaped = False
    index = 0
    while index < len(payload):
        current = payload[index]
        if in_string:
            output.append(current)
            if escaped:
                escaped = False
            elif current == 0x5C:  # backslash
                escaped = True
            elif current == 0x22:  # double quote
                in_string = False
        elif current == 0x22:
            in_string = True
            output.append(current)
        elif current == 0x2C:  # comma
            lookahead = index + 1
            while lookahead < len(payload) and payload[lookahead] in b" \t\r\n":
                lookahead += 1
            if lookahead >= len(payload) or payload[lookahead] not in b"}]":
                output.append(current)
        else:
            output.append(current)
        index += 1
    return bytes(output)


def json_shape(payload: bytes) -> dict[str, object]:
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        cleaned = _strip_json_trailing_commas(payload)
        if cleaned != payload:
            try:
                repaired_value = json.loads(cleaned)
            except (UnicodeDecodeError, json.JSONDecodeError):
                pass
            else:
                return {"json": False,
                        "json_after_trailing_comma_cleanup": True,
                        **_json_shape_value(repaired_value)}
        return {"json": False}
    return {"json": True, **_json_shape_value(value)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--client-id", required=True)
    parser.add_argument("--username", required=True)
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--topic", action="append", default=[],
                        help="subscription filter; repeat for multiple nonoverlapping filters")
    parser.add_argument("--listen-seconds", type=float, default=10.0)
    parser.add_argument("--max-messages", type=int, default=3)
    args = parser.parse_args()
    if (not 1 <= args.port <= 65535 or args.timeout <= 0
            or args.listen_seconds < 0 or args.max_messages < 1):
        parser.error("invalid port, timeout, listen duration, or message limit")
    password = getpass("MQTT password: ")
    packet = connect_packet(args.client_id, args.username, password)
    try:
        with socket.create_connection((args.host, args.port), timeout=args.timeout) as sock:
            sock.settimeout(args.timeout)
            sock.sendall(packet)
            connack = read_exact(sock, 4)
            if connack[:2] != b"\x20\x02" or connack[2] & 0xFE:
                raise ValueError("invalid MQTT 3.1.1 CONNACK")
            code = connack[3]
            print(json.dumps({
                "client_id": args.client_id,
                "mqtt_version": "3.1.1",
                "clean_session": True,
                "connack_code": code,
                "status": RETURN_CODES.get(code, "unknown_return_code"),
            }))
            if code != 0:
                return 1
            if args.topic:
                subscription_id = 1
                body = struct.pack("!H", subscription_id)
                for topic in args.topic:
                    if not topic:
                        raise ValueError("empty topic filter")
                    body += _mqtt_string(topic) + b"\x00"  # requested QoS 0
                sock.sendall(b"\x82" + _remaining_length(len(body)) + body)
                packet_type, suback = read_packet(sock)
                if packet_type != 9 or len(suback) < 3:
                    raise ValueError("expected MQTT SUBACK")
                returned_id = struct.unpack("!H", suback[:2])[0]
                grants = list(suback[2:])
                accepted = returned_id == subscription_id and len(grants) == len(args.topic)
                accepted = accepted and all(grant == 0 for grant in grants)
                print(json.dumps({"suback_packet_id": returned_id,
                                  "requested_qos": 0,
                                  "grants": grants,
                                  "topics_accepted": accepted}))
                if not accepted:
                    return 1
                deadline = time.monotonic() + args.listen_seconds
                messages = 0
                while messages < args.max_messages and time.monotonic() < deadline:
                    sock.settimeout(max(0.01, deadline - time.monotonic()))
                    try:
                        packet_type, body = read_packet(sock)
                    except socket.timeout:
                        break
                    if packet_type != 3 or len(body) < 2:
                        continue
                    topic_size = struct.unpack("!H", body[:2])[0]
                    if len(body) < 2 + topic_size:
                        continue
                    topic = body[2:2 + topic_size].decode("utf-8", errors="replace")
                    payload_offset = 2 + topic_size
                    # SUBACK granted QoS 0, so PUBLISH carries no packet ID.
                    qos = 0
                    payload = body[payload_offset:]
                    print(json.dumps({"message": messages + 1,
                                      "topic": topic,
                                      "qos": qos,
                                      "payload_bytes": len(payload),
                                      **json_shape(payload)}, ensure_ascii=False))
                    messages += 1
                print(json.dumps({"received_messages": messages,
                                  "listen_seconds": args.listen_seconds}))
            sock.sendall(b"\xe0\x00")  # DISCONNECT
            return 0
    except (OSError, ConnectionError, ValueError) as exc:
        print(json.dumps({"client_id": args.client_id,
                          "status": "transport_or_protocol_error",
                          "error_type": type(exc).__name__}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
