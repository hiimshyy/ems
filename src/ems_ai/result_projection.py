"""Versioned internal projection of persisted analytics into compact results.

This is a draft AI-side shape for review with EMS. It performs no delivery and
does not imply that EMS has approved a topic, API, event lifecycle, or ACK rule.
"""

from __future__ import annotations

from hashlib import sha256
from typing import Any, Mapping


PROJECTION_VERSION = "draft-1"


def _mapping(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{name} must be an object")
    return value


def _list(value: Any, name: str) -> list[Any]:
    if not isinstance(value, list):
        raise ValueError(f"{name} must be an array")
    return value


def _required(value: Mapping[str, Any], key: str, name: str) -> Any:
    if key not in value:
        raise ValueError(f"{name}.{key} is missing")
    return value[key]


def _result_id(report_id: str, index: int) -> str:
    return sha256(f"{PROJECTION_VERSION}\0{report_id}\0{index}".encode("utf-8")).hexdigest()


def project_report(report_id: str, report: Mapping[str, Any]) -> dict[str, Any]:
    """Project a saved report without changing its evidence or model outputs."""
    if not isinstance(report_id, str) or not report_id or report_id.strip() != report_id:
        raise ValueError("report_id must be a nonempty, trimmed string")
    analysis = _mapping(_required(report, "analysis", "report"), "analysis")
    streams = _list(_required(analysis, "streams", "analysis"), "analysis.streams")
    quality_events = _list(_required(analysis, "data_quality_events", "analysis"),
                           "analysis.data_quality_events")
    results: list[dict[str, Any]] = []

    def add(item: dict[str, Any]) -> None:
        results.append({"result_id": _result_id(report_id, len(results)), **item})

    for stream_value in streams:
        stream = _mapping(stream_value, "stream result")
        key = _mapping(_required(stream, "stream", "stream result"), "stream key")
        identity = {
            name: _required(key, name, "stream key")
            for name in ("source_id", "meter_id", "utility", "metric", "representation")
        }
        unit = _required(stream, "unit", "stream result")
        for detector, field in (("threshold", "threshold_detections"),
                                ("baseline", "baseline_detections")):
            for value in _list(_required(stream, field, "stream result"), field):
                detection = _mapping(value, field)
                add({
                    "kind": "anomaly", "detector": detector,
                    "stream": identity, "unit": unit,
                    **{name: _required(detection, name, field) for name in (
                        "status", "severity", "score", "event_type", "timestamp",
                        "window_start", "window_end", "model_version", "evidence",
                    )},
                })
        if _required(stream, "forecast", "stream result") is not None:
            forecast = _mapping(stream["forecast"], "forecast")
            output = _required(forecast, "result", "forecast")
            output = _mapping(output, "forecast.result") if output is not None else None
            add({
                "kind": "forecast", "stream": identity, "unit": unit,
                "status": _required(forecast, "status", "forecast"),
                "model_version": _required(forecast, "model_version", "forecast"),
                "reason": _required(forecast, "reason", "forecast"),
                "parameters": _required(forecast, "parameters", "forecast"),
                "origin": _required(output, "origin", "forecast.result") if output is not None else None,
                "resolution_seconds": _required(output, "resolution", "forecast.result") if output is not None else None,
                "training_samples": _required(output, "training_samples", "forecast.result") if output is not None else None,
                "points": _required(output, "points", "forecast.result") if output is not None else [],
            })
        if _required(stream, "condition", "stream result") is not None:
            condition = _mapping(stream["condition"], "condition")
            add({
                "kind": "condition", "stream": identity, "unit": unit,
                **{name: _required(condition, name, "condition") for name in (
                    "status", "investigation_priority", "score", "event_type",
                    "timestamp", "window_start", "window_end", "model_version", "evidence",
                )},
            })
    return {
        "projection_version": PROJECTION_VERSION,
        "report_id": report_id,
        "results": results,
        "data_quality_events": quality_events,
        "raw_decode_errors": _list(_required(report, "raw_decode_errors", "report"),
                                   "raw_decode_errors"),
    }
