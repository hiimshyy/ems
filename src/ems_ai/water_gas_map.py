"""Register maps for the main water, LNG and CNG stations (``ADDR`` 1).

Same snapshot algorithm as ``tram_tong_map`` (see its docstring for the word
cache, anchor, suspected data loss and provenance rules), applied to three more
topics. The differences come from the IoT register map as corrected by the PoC
cross-check against real payloads in ``docs/MQTT_CONTRACT_DRAFT.md`` (the IoT
map has the wrong type for the water and CNG totals):

* ``ADDR`` is a JSON **integer** here (a string on the electric topic). Only
  ``ADDR == 1`` is mapped. A readable frame for another ``ADDR`` (or none)
  carries no word of the main station: it is rejected as
  ``register_address_not_mapped`` and is not a data-loss evidence.
* There is no ``isTotal`` marker. A full frame is recognised by many plain
  numeric keys (digit-only names such as ``"7"``; 23-50 seen in full frames,
  at most 2 in deltas). ``FULL_FRAME_MIN_PLAIN_KEYS`` is the same PoC
  threshold ``scripts/export_water_gas_csv.py`` uses.
* A metric is 2 words (float32) or 4 words (float64). Word order differs per
  metric: float32 CDAB (``aN`` low word, ``aN+1`` high word) for water and CNG,
  float32 ABCD for the LNG flows and pressure, float64 ABCD for the LNG totals.
* Some raw units are not the unit the metric name promises. LNG flows arrive in
  m3/s and Nm3/s and are multiplied by 3600; LNG pressure arrives in Pa and is
  divided by 100000 to bar(a). The L1 entry keeps ``source_unit`` for these.

The encodings are PoC findings still awaiting IoT confirmation, not an approved
map. LNG/CNG temperature registers are not in the payload (gateway switched
them off) and are not mapped. Undocumented ``aN`` keys are only counted.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import math
import struct
from typing import Mapping

from .tram_tong_map import (
    SNAPSHOT_COMPLETE,
    SNAPSHOT_INCOMPLETE,
    SNAPSHOT_NO_FULL_FRAME,
    WORDS_CARRIED,
    WORDS_IN_MESSAGE,
    WORDS_MISSING,
    WORDS_STALE,
    FrameMapping,
    RegisterCache,
    float32_text,
    is_register_word,
)


REGISTER_MAP_VERSION = "water_gas_main_station_v1"
CACHE_STATE_VERSION = "water-gas-register-cache-v1"
ADDR = 1
# Full frames seen with 23-50 digit-only keys; deltas carry at most 2.
FULL_FRAME_MIN_PLAIN_KEYS = 10
# Measured 30.00 min for water; gas inferred, still to be confirmed by IoT.
FULL_FRAME_INTERVAL = timedelta(minutes=30)
# Gateway metadata keys that are neither words nor counted as ignored.
METADATA_KEYS = frozenset({"ADDR", "SN"})

FLOAT32_ABCD = "float32_abcd"
FLOAT32_CDAB = "float32_cdab"
FLOAT64_ABCD = "float64_abcd"
_WORDS_PER_ENCODING = {FLOAT32_ABCD: 2, FLOAT32_CDAB: 2, FLOAT64_ABCD: 4}


@dataclass(frozen=True)
class Param:
    """One metric: its words (in key order), their encoding and the unit conversion."""

    name: str
    unit: str
    keys: tuple[str, ...]
    encoding: str
    # Raw unit and the exact decimal factor that turns it into ``unit``.
    source_unit: str | None = None
    factor: Decimal | None = None

    def __post_init__(self) -> None:
        if len(self.keys) != _WORDS_PER_ENCODING[self.encoding]:
            raise ValueError(f"{self.name}: {self.encoding} needs "
                             f"{_WORDS_PER_ENCODING[self.encoding]} words")
        if (self.source_unit is None) != (self.factor is None):
            raise ValueError(f"{self.name}: source_unit and factor go together")


def _decode(param: Param, words: list[int]) -> str | None:
    """Decimal text of the metric in its final unit, or None if the words are not finite."""
    if param.encoding == FLOAT32_ABCD:
        text = float32_text(words[0], words[1])
    elif param.encoding == FLOAT32_CDAB:
        text = float32_text(words[1], words[0])
    else:
        value = struct.unpack(">d", struct.pack(">HHHH", *words))[0]
        text = format(Decimal(repr(value)), "f") if math.isfinite(value) else None
    if text is None:
        return None
    if param.factor is None:
        return text
    return format((Decimal(text) * param.factor).normalize(), "f")


@dataclass(frozen=True)
class Station:
    label: str
    topic: str
    source_id: str
    device_id: str
    params: tuple[Param, ...]
    documented_keys: frozenset[str] = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "documented_keys",
                           frozenset(key for p in self.params for key in p.keys))

    def cache_stream_key(self) -> str:
        return f'["register_cache","{self.topic}","{ADDR}"]'

    def cache_from_state_body(self, body: Mapping[str, object]) -> RegisterCache:
        return RegisterCache.from_state_body(body, self.documented_keys)

    def map_frame(self, payload: Mapping[str, object], cache: RegisterCache, *,
                  raw_event_id: str, received_at: datetime) -> FrameMapping:
        """Expand one gateway frame into a snapshot of every documented value."""
        if received_at.tzinfo is None:
            raise ValueError("received_at must carry a timezone")
        addr = payload.get("ADDR")
        if isinstance(addr, bool) or not isinstance(addr, int) or addr != ADDR:
            return FrameMapping("register_address_not_mapped", "ADDR", cache, None)
        plain_keys = sum(1 for key in payload if key.isascii() and key.isdigit())
        full = plain_keys >= FULL_FRAME_MIN_PLAIN_KEYS
        collected: dict[str, int] = {}
        ignored = 0
        for key, value in payload.items():
            if key in METADATA_KEYS:
                continue
            if key not in self.documented_keys:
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
        for param in self.params:
            entry: dict[str, object] = {"unit": param.unit, "value": None}
            if param.source_unit is not None:
                entry["source_unit"] = param.source_unit
            if any(key not in words for key in param.keys):
                entry["words"] = WORDS_MISSING
            else:
                if all(key in collected for key in param.keys):
                    entry["words"] = WORDS_IN_MESSAGE
                elif anchored and any(key not in refreshed for key in param.keys):
                    entry["words"] = WORDS_STALE
                else:
                    entry["words"] = WORDS_CARRIED
                text = _decode(param, [words[key] for key in param.keys])
                if text is None:
                    entry["issue"] = "non_finite_float"
                else:
                    entry["value"] = text
                    decoded += 1
            counts[entry["words"]] += 1
            parameters[param.name] = entry

        if not anchored:
            status, anchor_age, overdue = SNAPSHOT_NO_FULL_FRAME, None, None
        else:
            status = (SNAPSHOT_COMPLETE
                      if decoded == len(self.params) and counts[WORDS_STALE] == 0
                      else SNAPSHOT_INCOMPLETE)
            age = received_at - anchor_at
            anchor_age = age.total_seconds()
            overdue = age > FULL_FRAME_INTERVAL
        since_previous = (None if cache.previous_received_at is None
                          else (received_at - cache.previous_received_at).total_seconds())

        body: dict[str, object] = {
            "validation_scope": "register_frame",
            "register_map_version": REGISTER_MAP_VERSION,
            "source_id": self.source_id,
            "device_id": self.device_id,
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


def _utc_text(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _loss_body(reason: str | None, received_at: datetime | None) -> dict[str, object] | None:
    if reason is None:
        return None
    return {"reason": reason, "received_at": _utc_text(received_at)}


_PER_HOUR = Decimal(3600)
_PA_TO_BAR = Decimal("0.00001")
_TOPIC = "iwoclouddat/DAT/DAT_COMMON_0000/{}/r"

WATER = Station(
    "nuoc-tong", _TOPIC.format("PUMP001"), "PUMP001", "nuoc_tong",
    (
        Param("water_flow_rate_m3h", "m3/h", ("a3874", "a3875"), FLOAT32_CDAB),
        Param("water_total_volume_m3", "m3", ("a2610", "a2611"), FLOAT32_CDAB),
    ),
)

LNG = Station(
    "lng-tong", _TOPIC.format("GAS001"), "GAS001", "lng_tong",
    (
        Param("lng_actual_flow_rate_m3h", "m3/h", ("a30000", "a30001"), FLOAT32_ABCD,
              "m3/s", _PER_HOUR),
        Param("lng_normal_flow_rate_nm3h", "Nm3/h", ("a30002", "a30003"), FLOAT32_ABCD,
              "Nm3/s", _PER_HOUR),
        Param("lng_absolute_pressure_bar", "bar(a)", ("a30024", "a30025"), FLOAT32_ABCD,
              "Pa", _PA_TO_BAR),
        Param("lng_total_volume_m3", "m3", ("a30028", "a30029", "a30030", "a30031"),
              FLOAT64_ABCD),
        Param("lng_total_normal_volume_nm3", "Nm3", ("a30032", "a30033", "a30034", "a30035"),
              FLOAT64_ABCD),
    ),
)

CNG = Station(
    "cng-tong", _TOPIC.format("GAS002"), "GAS002", "cng_tong",
    (
        Param("cng_actual_flow_rate_m3h", "m3/h", ("a2013", "a2014"), FLOAT32_CDAB),
        Param("cng_normal_flow_rate_nm3h", "Nm3/h", ("a2009", "a2010"), FLOAT32_CDAB),
        Param("cng_total_volume_m3", "m3", ("a2610", "a2611"), FLOAT32_CDAB),
        Param("cng_total_normal_volume_nm3", "Nm3", ("a2810", "a2811"), FLOAT32_CDAB),
        Param("cng_absolute_pressure_bar", "bar(a)", ("a32677", "a32678"), FLOAT32_CDAB),
    ),
)

STATIONS: tuple[Station, ...] = (WATER, LNG, CNG)
STATIONS_BY_TOPIC: dict[str, Station] = {station.topic: station for station in STATIONS}
