"""Walk-forward baseline comparison from one persisted analysis snapshot.

This records evidence about forecast candidates. It does not deploy a model or
turn provisional anomaly rule labels into ground truth.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from typing import Any, Literal, Mapping

from .engine import StreamKey
from .forecast import Sample, compare_baselines
from .storage import SQLiteLedger


class ForecastEvaluationError(ValueError):
    """The persisted series or explicit evaluation plan is unusable."""


EVALUATION_SOURCE_FILES = ("forecast.py", "forecast_evaluation.py")
CARD_VERSION = "forecast-baselines-v3"


def evaluation_code_hash() -> str:
    """Fingerprint the baseline implementations and the evaluator itself."""
    digest = sha256()
    for name in EVALUATION_SOURCE_FILES:
        path = Path(__file__).parent / name
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(sha256(path.read_bytes()).digest())
    return digest.hexdigest()


@dataclass(frozen=True)
class ForecastEvaluationOutcome:
    model_doc_id: str
    status: str
    best_mae_model: str | None


def _positive(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ForecastEvaluationError(f"{name} must be a positive integer")
    return value


def _samples(observations: list[Any], resolution: timedelta, max_points: int) -> list[Sample]:
    by_time: dict[datetime, Sample] = {}
    for value in observations:
        if not isinstance(value, Mapping):
            raise ForecastEvaluationError("observation must be an object")
        stamp_text = value.get("timestamp")
        if not isinstance(stamp_text, str):
            raise ForecastEvaluationError("observation timestamp is missing")
        try:
            stamp = datetime.fromisoformat(stamp_text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ForecastEvaluationError("observation timestamp is invalid") from exc
        if stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
            raise ForecastEvaluationError("observation timestamp must be UTC")
        if stamp in by_time:
            raise ForecastEvaluationError("duplicate observation timestamp")
        quality = value.get("quality")
        if quality not in {"valid", "missing", "invalid", "estimated", "late"}:
            raise ForecastEvaluationError("unknown observation quality")
        numeric = value.get("value")
        if numeric is not None and (
            isinstance(numeric, bool) or not isinstance(numeric, (int, float))
            or not isfinite(numeric)
        ):
            raise ForecastEvaluationError("observation value must be finite or null")
        by_time[stamp] = Sample(stamp, numeric, quality_ok=quality == "valid" and numeric is not None)
    if not by_time:
        return []
    first, last = min(by_time), max(by_time)
    span = last - first
    if span % resolution != timedelta(0):
        raise ForecastEvaluationError("observation timestamps do not fit bucket resolution")
    count = span // resolution + 1
    if count > max_points:
        raise ForecastEvaluationError(f"series needs {count} points; max_points is {max_points}")
    if any((stamp - first) % resolution != timedelta(0) for stamp in by_time):
        raise ForecastEvaluationError("observation timestamps are off the bucket grid")
    return [by_time.get(first + index * resolution,
                        Sample(first + index * resolution, None, False))
            for index in range(count)]


def evaluate_forecast_report(
    ledger: SQLiteLedger,
    *,
    report_id: str,
    stream_key: StreamKey,
    steps_ahead: int,
    moving_window: int,
    seasonal_period: int,
    min_evaluated: int,
    max_points: int,
    value_domain: Literal["signed", "nonnegative"],
) -> ForecastEvaluationOutcome:
    """Compare all five baselines fairly and persist an immutable model card.

    `best_mae_model` is a candidate recommendation when enough held-out targets
    exist, not an activated model. Common warmup prevents a short-history model
    from getting extra easy test origins.
    """
    for name, value in (("steps_ahead", steps_ahead), ("moving_window", moving_window),
                        ("seasonal_period", seasonal_period), ("min_evaluated", min_evaluated),
                        ("max_points", max_points)):
        _positive(name, value)
    if not isinstance(stream_key, StreamKey):
        raise ForecastEvaluationError("stream_key must be an exact StreamKey")
    if not isinstance(report_id, str) or not report_id or report_id.strip() != report_id:
        raise ForecastEvaluationError("report_id must be a nonempty, trimmed string")
    if value_domain not in {"signed", "nonnegative"}:
        raise ForecastEvaluationError("value_domain must be signed or nonnegative")
    report = ledger.get_document("results", report_id)
    if report is None:
        raise ForecastEvaluationError("report not found")
    try:
        seconds = report["config"]["bucket_width_seconds"]
        streams = report["analysis"]["streams"]
    except (KeyError, TypeError) as exc:
        raise ForecastEvaluationError("report lacks config or stream results") from exc
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not isfinite(seconds) or seconds <= 0:
        raise ForecastEvaluationError("report has invalid bucket width")
    resolution = timedelta(seconds=seconds)
    identity = {
        "source_id": stream_key.source_id, "meter_id": stream_key.meter_id,
        "utility": stream_key.utility.value, "metric": stream_key.metric,
        "representation": stream_key.representation,
    }
    matches = [item for item in streams if item.get("stream") == identity]
    if len(matches) != 1:
        raise ForecastEvaluationError("report must contain exactly one matching stream")
    observations = matches[0].get("observations")
    if not isinstance(observations, list):
        raise ForecastEvaluationError("stream observations are missing")
    configured_streams = report["config"].get("streams")
    if not isinstance(configured_streams, list):
        raise ForecastEvaluationError("report has no stream plans")
    configured = [item for item in configured_streams if isinstance(item, Mapping)
                  and item.get("key") == identity]
    if len(configured) != 1 or not isinstance(configured[0].get("plan"), Mapping):
        raise ForecastEvaluationError("report has no matching stream plan")
    forecast_plan = configured[0]["plan"].get("forecast")
    if forecast_plan is not None:
        if not isinstance(forecast_plan, Mapping) or forecast_plan.get("value_domain") != value_domain:
            raise ForecastEvaluationError("value_domain differs from the source forecast plan")
    samples = _samples(observations, resolution, max_points)
    if value_domain == "nonnegative" and any(
        sample.quality_ok and sample.value is not None and sample.value < 0
        for sample in samples
    ):
        raise ForecastEvaluationError("nonnegative stream contains a negative valid observation")
    comparisons = compare_baselines(
        samples, resolution=resolution, steps_ahead=steps_ahead,
        moving_window=moving_window, seasonal_period=seasonal_period,
        value_domain=value_domain,
    ) if samples else {}
    fold_counts = {
        (item.evaluated, item.skipped_invalid_target,
         item.skipped_invalid_history, item.skipped_insufficient_history)
        for item in comparisons.values()
    }
    if len(fold_counts) > 1:
        raise ForecastEvaluationError("forecast candidates were not evaluated on common folds")
    candidate_rows = [asdict(item) for item in comparisons.values()]
    enough_folds = len(comparisons) == 5 and all(
        item.evaluated >= min_evaluated and item.mae is not None
        for item in comparisons.values()
    )
    eligible = [item for item in comparisons.values() if item.out_of_domain_predictions == 0]
    best = min(eligible, key=lambda item: item.mae).model if enough_folds and eligible else None
    status = ("evaluated" if best is not None else
              "no_in_domain_candidate" if enough_folds else "insufficient_data")
    body = {
        "card_version": CARD_VERSION,
        "source_report_id": report_id,
        "source_engine_code_hash": report.get("engine_code_hash"),
        "evaluation_code_hash": evaluation_code_hash(),
        "evaluation_code_hash_scope": list(EVALUATION_SOURCE_FILES),
        "stream": identity,
        "resolution_seconds": resolution.total_seconds(),
        "steps_ahead": steps_ahead,
        "moving_window": moving_window,
        "seasonal_period": seasonal_period,
        "min_evaluated": min_evaluated,
        "max_points": max_points,
        "value_domain": value_domain,
        "grid_points": len(samples),
        "status": status,
        "best_mae_model": best,
        "selection_rule": "lowest MAE among candidates on common folds with no out-of-domain predictions; ties use built-in order",
        "candidates": candidate_rows,
        "activation_status": "not_deployed",
    }
    canonical = json.dumps(body, sort_keys=True, ensure_ascii=False,
                           separators=(",", ":"), allow_nan=False)
    doc_id = sha256(canonical.encode("utf-8")).hexdigest()
    ledger.append_document("models", doc_id, body)
    return ForecastEvaluationOutcome(doc_id, status, best)
