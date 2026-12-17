"""Register map for the main electric station (SELEC MFM384, measurement group).

Only the MQTT keys listed in the user-provided register map for the main
station measurement group are collected. Every other key in the gateway frame
(configuration registers, undocumented ``aN`` keys, ``type``/``sign`` ...) is
ignored and only counted. Each metric spans two consecutive 16-bit words
``aN`` (high word) and ``aN+1`` (low word) forming an IEEE 754 big-endian
(ABCD) float32.

Gateway framing (confirmed by the user): a full frame is sent at gateway
start-up and every 30 minutes; every other message carries only the words that
changed. The full frame is recognised by ``isTotal: 1`` (the only marker seen
in L0; that frame held all 70 documented keys). ``isTotal`` is read only as
the framing marker, never collected as a value.

Snapshot algorithm, applied per message in L0 arrival order:

1. Overlay the documented words carried by the message on the word cache
   (full and delta frames alike), so every message yields all 35 values that
   have ever been seen.
2. A full frame becomes the new *anchor*, resets the refreshed-key set to the
   keys it carried and clears any suspected data loss; a delta adds its keys
   to that set.
3. A suspected data loss empties the refreshed-key set without moving the
   anchor, because a held word may have changed in a message that never
   arrived. The gateway status frame (no ``ADDR``, sent when the gateway
   reconnects to the broker) is such evidence and is handled here; callers
   with evidence outside one payload (capture backlog, arrival gap) apply
   ``mark_data_loss`` before mapping the next frame. A rejected frame that
   may belong to ADDR "1" is evidence too, because the words it carried never
   reach the cache: callers pass every rejection on this topic, unreadable
   payloads included, to ``mark_rejected_frame``, which leaves out frames
   addressed to another meter.
4. Each value states its provenance: ``in_message`` (both words in this
   message), ``carried`` (every word refreshed since the anchor and any later
   loss, some by an earlier message), ``stale`` (anchored, and some word not
   refreshed since the anchor or a later loss) or ``missing_word`` (never
   seen).
5. The snapshot is ``complete`` only when anchored and every value is decoded
   and not stale; otherwise ``incomplete`` or ``no_full_frame_yet``.

Lost deltas without such evidence (QoS 0 drops) are invisible in the payload;
the next full frame bounds their effect. ``full_frame_overdue`` marks a
snapshot whose anchor is older than the confirmed 30-minute interval; no grace
tolerance has been agreed, so downstream policy must decide how to treat it.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import math
import struct
from typing import Mapping


REGISTER_MAP_VERSION = "tram_tong_mfm384_measurement_v4"
CACHE_STATE_VERSION = "tram-tong-register-cache-v3"
FULL_FRAME_MARKER = "isTotal"
# Keys of the status frame (no ADDR) seen on this topic after each gateway
# reconnect. Extra keys are tolerated; every listed key must be present.
GATEWAY_STATUS_KEYS = frozenset({
    "CLIENT_ID", "DNS", "FWVer", "TAC", "TYPE", "UPDATE_OK_FLAG", "softVersion",
})
GATEWAY_STATUS_FRAME = "gateway_status_frame"
FULL_FRAME_INTERVAL = timedelta(minutes=30)
TOPIC = "iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r"
ADDR = "1"
SOURCE_ID = "F06265036767"
DEVICE_ID = "tram_tong_mfm384"

# (high-word offset N, parameter name, unit). Unit "-" is dimensionless.
REGISTERS: tuple[tuple[int, str, str], ...] = (
    (0, "voltage_phase_a_v", "V"),
    (2, "voltage_phase_b_v", "V"),
    (4, "voltage_phase_c_v", "V"),
    (16, "current_phase_a_a", "A"),
    (18, "current_phase_b_a", "A"),
    (20, "current_phase_c_a", "A"),
    (22, "average_current_a", "A"),
    (24, "active_power_phase_a_kw", "kW"),
    (26, "active_power_phase_b_kw", "kW"),
    (28, "active_power_phase_c_kw", "kW"),
    (36, "reactive_power_phase_a_kvar", "kVAr"),
    (38, "reactive_power_phase_b_kvar", "kVAr"),
    (40, "reactive_power_phase_c_kvar", "kVAr"),
    (42, "total_active_power_kw", "kW"),
    (44, "total_apparent_power_kva", "kVA"),
    (46, "total_reactive_power_kvar", "kVAr"),
    (48, "power_factor_phase_a", "-"),
    (50, "power_factor_phase_b", "-"),
    (52, "power_factor_phase_c", "-"),
    (54, "total_power_factor", "-"),
    (56, "frequency_hz", "Hz"),
    (58, "active_energy_import_kwh", "kWh"),
    (64, "daily_max_active_power_kw", "kW"),
    (66, "daily_min_active_power_kw", "kW"),
    (72, "peak_apparent_power_kva", "kVA"),
    (74, "active_energy_export_kwh", "kWh"),
    (102, "peak_current_phase_a_a", "A"),
    (104, "peak_current_phase_b_a", "A"),
    (106, "peak_current_phase_c_a", "A"),
    (144, "thd_voltage_phase_a_percent", "%"),
    (146, "thd_voltage_phase_b_percent", "%"),
    (148, "thd_voltage_phase_c_percent", "%"),
    (156, "thd_current_phase_a_percent", "%"),
    (158, "thd_current_phase_b_percent", "%"),
    (160, "thd_current_phase_c_percent", "%"),
)

DOCUMENTED_KEYS: frozenset[str] = frozenset(
    key for offset, _, _ in REGISTERS for key in (f"a{offset}", f"a{offset + 1}")
)

# Provenance of the two words used for a value.
WORDS_IN_MESSAGE = "in_message"
WORDS_CARRIED = "carried"
WORDS_STALE = "stale"
WORDS_MISSING = "missing_word"

SNAPSHOT_COMPLETE = "complete"
SNAPSHOT_INCOMPLETE = "incomplete"
SNAPSHOT_NO_FULL_FRAME = "no_full_frame_yet"


def is_register_word(value: object) -> bool:
    return (isinstance(value, int) and not isinstance(value, bool)
            and 0 <= value <= 0xFFFF)


def float32_text(high: int, low: int) -> str | None:
    """Shortest decimal text that round-trips the ABCD float32; None if non-finite."""
    packed = struct.pack(">HH", high, low)
    value = struct.unpack(">f", packed)[0]
    if not math.isfinite(value):
        return None
    for digits in range(1, 10):
        text = f"{value:.{digits}g}"
        try:
            repacked = struct.pack(">f", float(text))
        except OverflowError:
            continue  # a short text just above the largest float32 cannot round-trip
        if repacked == packed:
            return format(Decimal(text), "f")
    return format(Decimal(repr(value)), "f")


def cache_stream_key() -> str:
    return f'["register_cache","{TOPIC}","{ADDR}"]'


def _utc_text(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("register cache timestamp must be a string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("register cache timestamp must carry a timezone")
    return parsed.astimezone(timezone.utc)


def validate_cached_words(words: object, documented_keys: frozenset[str] = DOCUMENTED_KEYS
                          ) -> dict[str, int]:
    if not isinstance(words, Mapping):
        raise ValueError("register cache state must hold a words object")
    result: dict[str, int] = {}
    for key, value in words.items():
        if key not in documented_keys or not is_register_word(value):
            raise ValueError("register cache state holds an invalid word")
        result[key] = value
    return result


def _loss_body(reason: str | None, received_at: datetime | None) -> dict[str, object] | None:
    if reason is None:
        return None
    return {"reason": reason, "received_at": _utc_text(received_at)}


@dataclass(frozen=True)
class RegisterCache:
    """Latest documented words, the anchoring full frame, the keys refreshed
    since that anchor or a later suspected loss, and that loss (if any)."""

    words: dict[str, int] = field(default_factory=dict)
    refreshed: frozenset[str] = frozenset()
    anchor_raw_event_id: str | None = None
    anchor_received_at: datetime | None = None
    previous_received_at: datetime | None = None
    loss_reason: str | None = None
    loss_received_at: datetime | None = None

    def to_state_body(self) -> dict[str, object]:
        return {
            "words": dict(sorted(self.words.items())),
            "refreshed_since_reset": sorted(self.refreshed),
            "anchor_raw_event_id": self.anchor_raw_event_id,
            "anchor_received_at": _utc_text(self.anchor_received_at),
            "previous_received_at": _utc_text(self.previous_received_at),
            "suspected_loss": _loss_body(self.loss_reason, self.loss_received_at),
        }

    @classmethod
    def from_state_body(cls, body: Mapping[str, object],
                        documented_keys: frozenset[str] = DOCUMENTED_KEYS) -> "RegisterCache":
        """Restore a saved cache; ``documented_keys`` is the key set of the station that saved it."""
        words = validate_cached_words(body.get("words"), documented_keys)
        refreshed = body.get("refreshed_since_reset")
        if (not isinstance(refreshed, list)
                or any(key not in words for key in refreshed)):
            raise ValueError("register cache refreshed keys are invalid")
        anchor_id = body.get("anchor_raw_event_id")
        if anchor_id is not None and (not isinstance(anchor_id, str) or not anchor_id):
            raise ValueError("register cache anchor ID is invalid")
        anchor_at = _parse_utc(body.get("anchor_received_at"))
        if (anchor_id is None) != (anchor_at is None):
            raise ValueError("register cache anchor is inconsistent")
        loss = body.get("suspected_loss")
        loss_reason = loss_at = None
        if loss is not None:
            if not isinstance(loss, Mapping) or set(loss) != {"reason", "received_at"}:
                raise ValueError("register cache loss marker is invalid")
            loss_reason, loss_at = loss["reason"], _parse_utc(loss["received_at"])
            if not isinstance(loss_reason, str) or not loss_reason or loss_at is None:
                raise ValueError("register cache loss marker is invalid")
        return cls(words, frozenset(refreshed), anchor_id, anchor_at,
                   _parse_utc(body.get("previous_received_at")), loss_reason, loss_at)


@dataclass(frozen=True)
class FrameMapping:
    """Mapping outcome; ``error`` set means no snapshot is produced.

    The cache is returned unchanged for rejected frames, except that a gateway
    status frame (``error == GATEWAY_STATUS_FRAME``) marks a suspected loss.
    Callers then apply ``mark_rejected_frame`` to every rejection.
    """

    error: str | None
    field: str | None
    cache: RegisterCache
    body: dict[str, object] | None


def mark_data_loss(cache: RegisterCache, *, reason: str,
                   received_at: datetime) -> RegisterCache:
    """Return the cache with every held word counted as possibly stale.

    A word counts as refreshed again once a later message carries it; the next
    full frame clears the marker. ``map_frame`` applies this to the gateway
    status frame itself and ``mark_rejected_frame`` to other rejected frames;
    callers apply it for other evidence (capture backlog, arrival gap) before
    mapping the first frame after the suspected loss.
    """
    if not isinstance(reason, str) or not reason:
        raise ValueError("data loss reason must be a non-empty string")
    if received_at.tzinfo is None:
        raise ValueError("received_at must carry a timezone")
    return replace(cache, refreshed=frozenset(), loss_reason=reason,
                   loss_received_at=received_at)


# Rejection codes that are not evidence of a data loss: the payload was read
# and is not addressed to ADDR "1", so it carried no word of this meter.
REJECTIONS_WITHOUT_LOSS = frozenset({"register_address_not_mapped"})


def mark_rejected_frame(cache: RegisterCache, *, code: str,
                        received_at: datetime) -> RegisterCache:
    """Return the cache after a rejected frame on the main-station topic.

    Every rejection except ``register_address_not_mapped`` is a suspected data
    loss, with the rejection code as its reason. An unreadable payload
    (``parse_json_object`` error) may have been an ADDR "1" frame, and an
    ADDR "1" frame with an invalid marker or word is dropped whole; either way
    the words it carried never reach the cache. A readable frame not addressed
    to ADDR "1" carries no word of this meter, so the cache is returned as is.
    ``map_frame`` has already marked a gateway status frame; marking it again
    changes nothing.
    """
    if code in REJECTIONS_WITHOUT_LOSS:
        return cache
    return mark_data_loss(cache, reason=code, received_at=received_at)


def _is_gateway_status_frame(payload: Mapping[str, object]) -> bool:
    return "ADDR" not in payload and GATEWAY_STATUS_KEYS.issubset(payload)


def _is_full_frame(payload: Mapping[str, object]) -> bool | None:
    """True for a full frame, False for a delta, None for an invalid marker."""
    if FULL_FRAME_MARKER not in payload:
        return False
    marker = payload[FULL_FRAME_MARKER]
    if isinstance(marker, int) and not isinstance(marker, bool) and marker == 1:
        return True
    return None


def map_frame(payload: Mapping[str, object], cache: RegisterCache, *,
              raw_event_id: str, received_at: datetime) -> FrameMapping:
    """Expand one gateway frame into a snapshot of every documented value."""
    if received_at.tzinfo is None:
        raise ValueError("received_at must carry a timezone")
    if _is_gateway_status_frame(payload):
        marked = mark_data_loss(cache, reason=GATEWAY_STATUS_FRAME, received_at=received_at)
        return FrameMapping(GATEWAY_STATUS_FRAME, None, marked, None)
    addr = payload.get("ADDR")
    if not isinstance(addr, str) or addr != ADDR:
        return FrameMapping("register_address_not_mapped", "ADDR", cache, None)
    full = _is_full_frame(payload)
    if full is None:
        return FrameMapping("invalid_full_frame_marker", FULL_FRAME_MARKER, cache, None)
    collected: dict[str, int] = {}
    ignored = 0
    for key, value in payload.items():
        if key in ("ADDR", FULL_FRAME_MARKER):
            continue
        if key not in DOCUMENTED_KEYS:
            ignored += 1
            continue
        if not is_register_word(value):
            return FrameMapping("invalid_register_word", key, cache, None)
        collected[key] = value

    words = {**cache.words, **collected}
    if full:
        refreshed = frozenset(collected)
        anchor_id, anchor_at = raw_event_id, received_at
        loss_reason, loss_at = None, None
    else:
        refreshed = cache.refreshed | frozenset(collected)
        anchor_id, anchor_at = cache.anchor_raw_event_id, cache.anchor_received_at
        loss_reason, loss_at = cache.loss_reason, cache.loss_received_at
    anchored = anchor_at is not None

    parameters: dict[str, dict[str, object]] = {}
    counts = {WORDS_IN_MESSAGE: 0, WORDS_CARRIED: 0, WORDS_STALE: 0, WORDS_MISSING: 0}
    decoded = 0
    for offset, name, unit in REGISTERS:
        pair = (f"a{offset}", f"a{offset + 1}")
        entry: dict[str, object] = {"unit": unit, "value": None}
        if any(key not in words for key in pair):
            entry["words"] = WORDS_MISSING
        else:
            if all(key in collected for key in pair):
                entry["words"] = WORDS_IN_MESSAGE
            elif anchored and any(key not in refreshed for key in pair):
                entry["words"] = WORDS_STALE
            else:
                entry["words"] = WORDS_CARRIED
            text = float32_text(words[pair[0]], words[pair[1]])
            if text is None:
                entry["issue"] = "non_finite_float"
            else:
                entry["value"] = text
                decoded += 1
        counts[entry["words"]] += 1
        parameters[name] = entry

    if not anchored:
        status, anchor_age, overdue = SNAPSHOT_NO_FULL_FRAME, None, None
    else:
        status = (SNAPSHOT_COMPLETE
                  if decoded == len(REGISTERS) and counts[WORDS_STALE] == 0
                  else SNAPSHOT_INCOMPLETE)
        age = received_at - anchor_at
        anchor_age = age.total_seconds()
        overdue = age > FULL_FRAME_INTERVAL
    since_previous = (None if cache.previous_received_at is None
                      else (received_at - cache.previous_received_at).total_seconds())

    body: dict[str, object] = {
        "validation_scope": "register_frame",
        "register_map_version": REGISTER_MAP_VERSION,
        "source_id": SOURCE_ID,
        "device_id": DEVICE_ID,
        "addr": ADDR,
        "observed_at": None,
        "frame_type": "full" if full else "delta",
        "snapshot": {
            "status": status,
            "anchor_raw_event_id": anchor_id,
            "anchor_received_at": _utc_text(anchor_at),
            "anchor_age_seconds": anchor_age,
            "full_frame_interval_seconds": FULL_FRAME_INTERVAL.total_seconds(),
            "full_frame_overdue": overdue,
            "seconds_since_previous_frame": since_previous,
            "suspected_loss": _loss_body(loss_reason, loss_at),
            "values_in_message": counts[WORDS_IN_MESSAGE],
            "values_carried": counts[WORDS_CARRIED],
            "values_stale": counts[WORDS_STALE],
            "values_missing": counts[WORDS_MISSING],
        },
        "documented_words_in_message": len(collected),
        "ignored_key_count": ignored,
        "parameters": parameters,
    }
    updated = RegisterCache(words, refreshed, anchor_id, anchor_at, received_at,
                            loss_reason, loss_at)
    return FrameMapping(None, None, updated, body)
