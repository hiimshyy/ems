"""Join immutable, versioned L3 labels to causal feature rows.

The split is by observation time. No label is inferred from a measurement or
engineering threshold here; callers select one label version explicitly.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from heapq import heappop, heappush
from types import MappingProxyType
from typing import Iterable, Mapping, Sequence

from .features import FeatureRow


class DatasetError(ValueError):
    """Dataset inputs are ambiguous or would leak information across a split."""


def _utc(name: str, value: datetime) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise DatasetError(f"{name} must be timezone-aware UTC")


def _identifier(name: str, value: str) -> None:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise DatasetError(f"{name} must be a nonempty, trimmed string")


@dataclass(frozen=True, slots=True)
class VersionedLabel:
    """A label applies to stream samples in half-open ``[start, end)``.

    ``created_at`` records when the label became available. It may be later
    than the observation, for example after operator verification.
    """

    label_id: str
    stream_id: str
    start: datetime
    end: datetime
    value: str
    source: str
    version: str
    created_at: datetime
    provenance: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in ("label_id", "stream_id", "value", "source", "version"):
            _identifier(name, getattr(self, name))
        for name in ("start", "end", "created_at"):
            _utc(name, getattr(self, name))
        if self.start >= self.end:
            raise DatasetError("label end must follow start")
        if not isinstance(self.provenance, Mapping):
            raise DatasetError("provenance must be a mapping")
        for key, value in self.provenance.items():
            _identifier("provenance key", key)
            _identifier("provenance value", value)
        object.__setattr__(self, "provenance", MappingProxyType(dict(self.provenance)))


@dataclass(frozen=True, slots=True)
class LabeledRow:
    features: FeatureRow
    label: VersionedLabel

    @property
    def target(self) -> str:
        return self.label.value

    @property
    def predictors(self) -> Mapping[str, float | None]:
        """Only causal L2 values; the current sample is excluded."""
        return self.features.features


@dataclass(frozen=True, slots=True)
class DatasetSplit:
    label_version: str
    split_at: datetime
    train: tuple[LabeledRow, ...]
    test: tuple[LabeledRow, ...]
    unlabeled: tuple[FeatureRow, ...]


def build_labeled_dataset(
    rows: Sequence[FeatureRow],
    labels: Iterable[VersionedLabel],
    *,
    label_version: str,
    split_at: datetime,
    allow_retrospective_train_labels: bool = False,
) -> DatasetSplit:
    """Join labels by stream and event time, then split at ``split_at``.

    A training label created after ``split_at`` is rejected by default because
    it would not have been known at a simulated training date. Test labels may
    be verified later. The explicit opt-in supports retrospective research.
    Missing observations and incomplete feature vectors are retained.
    """
    _identifier("label_version", label_version)
    _utc("split_at", split_at)
    if not isinstance(allow_retrospective_train_labels, bool):
        raise DatasetError("allow_retrospective_train_labels must be a boolean")

    if any(not isinstance(row, FeatureRow) for row in rows):
        raise DatasetError("every row must be a FeatureRow")
    ordered_rows = sorted(rows, key=lambda row: (row.timestamp, row.stream_id))
    row_keys: set[tuple[str, datetime]] = set()
    streams: set[str] = set()
    for row in ordered_rows:
        _utc("feature timestamp", row.timestamp)
        key = row.stream_id, row.timestamp
        if key in row_keys:
            raise DatasetError(f"duplicate feature row for {key!r}")
        row_keys.add(key)
        streams.add(row.stream_id)

    by_stream: dict[str, list[VersionedLabel]] = {}
    label_ids: set[str] = set()
    for label in labels:
        if not isinstance(label, VersionedLabel):
            raise DatasetError("every label must be a VersionedLabel")
        if label.version != label_version or label.stream_id not in streams:
            continue
        if label.label_id in label_ids:
            raise DatasetError(f"duplicate label_id: {label.label_id!r}")
        label_ids.add(label.label_id)
        if label.start < split_at < label.end:
            raise DatasetError(f"label {label.label_id!r} crosses the train/test split")
        by_stream.setdefault(label.stream_id, []).append(label)
    for stream_labels in by_stream.values():
        stream_labels.sort(key=lambda item: (item.start, item.end, item.label_id))

    row_groups: dict[str, list[FeatureRow]] = {}
    for row in ordered_rows:
        row_groups.setdefault(row.stream_id, []).append(row)

    train: list[LabeledRow] = []
    test: list[LabeledRow] = []
    unlabeled: list[FeatureRow] = []
    for stream_id, stream_rows in row_groups.items():
        stream_labels = by_stream.get(stream_id, [])
        next_label = 0
        active: dict[str, VersionedLabel] = {}
        expiry: list[tuple[datetime, str]] = []
        for row in stream_rows:
            stamp = row.timestamp
            while next_label < len(stream_labels) and stream_labels[next_label].start <= stamp:
                label = stream_labels[next_label]
                active[label.label_id] = label
                heappush(expiry, (label.end, label.label_id))
                next_label += 1
            while expiry and expiry[0][0] <= stamp:
                _, label_id = heappop(expiry)
                active.pop(label_id, None)
            if len(active) > 1:
                raise DatasetError(f"multiple labels match stream {stream_id!r} at {stamp.isoformat()}")
            if not active:
                unlabeled.append(row)
                continue
            label = next(iter(active.values()))
            labeled = LabeledRow(row, label)
            if stamp < split_at:
                if label.created_at > split_at and not allow_retrospective_train_labels:
                    raise DatasetError(
                        f"training label {label.label_id!r} was created after split_at"
                    )
                train.append(labeled)
            else:
                test.append(labeled)

    train.sort(key=lambda item: (item.features.timestamp, item.features.stream_id))
    test.sort(key=lambda item: (item.features.timestamp, item.features.stream_id))
    unlabeled.sort(key=lambda item: (item.timestamp, item.stream_id))
    return DatasetSplit(label_version, split_at, tuple(train), tuple(test), tuple(unlabeled))
