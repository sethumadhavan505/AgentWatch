"""Pre-flight validation for computational events and evidence envelopes."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, is_dataclass
from datetime import UTC, datetime
from typing import Any

JITTER_TOLERANCE_SECONDS = 1.0
_EVENT_FIELDS = ("event_id", "tenant_id", "interp_id", "normalizer", "kind", "operation")
_EVIDENCE_FIELDS = ("obs_id", "tenant_id", "sensor", "source_kind", "received_at", "payload_sha256")


@dataclass(frozen=True, slots=True)
class ValidationWarning:
    code: str
    message: str
    event_id: str | None = None


@dataclass(slots=True)
class ValidationReport:
    total: int = 0
    invalid_count: int = 0
    warnings: list[ValidationWarning] = field(default_factory=list)

    @property
    def valid(self) -> bool:
        return not self.warnings

    @property
    def valid_count(self) -> int:
        return self.total - self.invalid_count


def _as_mapping(value: Any) -> Mapping[str, Any] | None:
    if isinstance(value, Mapping):
        return value
    if is_dataclass(value) and hasattr(value, "to_dict"):
        converted = value.to_dict()
        return converted if isinstance(converted, Mapping) else None
    return None


def _timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _event_time(event: Mapping[str, Any]) -> tuple[Any, str | None]:
    temporal = event.get("time")
    if isinstance(temporal, Mapping):
        return temporal.get("start"), temporal.get("ordering_key")
    return event.get("observed_at", event.get("timestamp")), None


def _stream_key(event: Mapping[str, Any], ordering_key: str | None) -> str | None:
    if ordering_key:
        return ordering_key
    for key in ("thread_id", "stream_id", "trace_id"):
        value = event.get(key)
        if value:
            return str(value)
    attrs = event.get("attributes")
    if isinstance(attrs, Mapping):
        for key in ("thread_id", "stream_id", "trace_id"):
            if attrs.get(key):
                return str(attrs[key])
    run_key = event.get("run_key")
    if isinstance(run_key, (list, tuple)) and run_key:
        return ":".join(str(part) for part in run_key)
    return None


def validate_event_stream(
    events: Iterable[Any],
    jitter_tolerance_seconds: float = JITTER_TOLERANCE_SECONDS,
) -> ValidationReport:
    """Validate event/evidence envelopes, duplicate IDs, and per-stream timestamp order."""
    if (
        not isinstance(jitter_tolerance_seconds, (int, float))
        or not math.isfinite(jitter_tolerance_seconds)
        or jitter_tolerance_seconds < 0
    ):
        raise ValueError("jitter_tolerance_seconds must be a finite, non-negative number")

    report = ValidationReport()
    seen_ids: set[str] = set()
    last_by_stream: dict[str, datetime] = {}

    for item in events:
        report.total += 1
        event = _as_mapping(item)
        if event is None:
            report.invalid_count += 1
            report.warnings.append(
                ValidationWarning("MISSING_FIELD", "Envelope must be a mapping.")
            )
            continue

        invalid = False
        is_evidence = "obs_id" in event and "event_id" not in event
        required = _EVIDENCE_FIELDS if is_evidence else _EVENT_FIELDS
        identifier_value = event.get("obs_id" if is_evidence else "event_id")
        identifier = str(identifier_value) if identifier_value is not None else None

        for field_name in required:
            if event.get(field_name) is None:
                invalid = True
                report.warnings.append(
                    ValidationWarning(
                        "MISSING_FIELD",
                        f"Missing required field '{field_name}'.",
                        identifier,
                    )
                )

        if identifier is not None:
            if identifier in seen_ids:
                invalid = True
                report.warnings.append(
                    ValidationWarning(
                        "DUPLICATE_EVENT_ID",
                        f"Duplicate identifier '{identifier}'.",
                        identifier,
                    )
                )
            seen_ids.add(identifier)

        if is_evidence:
            raw_time = event.get("observed_at")
            sensor = event.get("sensor")
            stream_key = (
                str(sensor.get("instance_id"))
                if isinstance(sensor, Mapping) and sensor.get("instance_id")
                else None
            )
        else:
            raw_time, ordering_key = _event_time(event)
            stream_key = _stream_key(event, ordering_key)

        if raw_time is not None:
            parsed = _timestamp(raw_time)
            if parsed is None:
                invalid = True
                report.warnings.append(
                    ValidationWarning(
                        "INVALID_TIMESTAMP",
                        "Timestamp is not a valid ISO-8601 value.",
                        identifier,
                    )
                )
            elif stream_key is not None:
                previous = last_by_stream.get(stream_key)
                if previous is not None:
                    delta = (parsed - previous).total_seconds()
                    if delta < -jitter_tolerance_seconds:
                        invalid = True
                        report.warnings.append(
                            ValidationWarning(
                                "CLOCK_SKEW_DETECTED",
                                f"Timestamp moved backwards by {-delta:.3f}s "
                                f"on stream '{stream_key}'.",
                                identifier,
                            )
                        )
                if previous is None or parsed > previous:
                    last_by_stream[stream_key] = parsed

        if invalid:
            report.invalid_count += 1

    return report
