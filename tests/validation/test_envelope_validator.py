from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from panoptis.validation.envelope import validate_event_stream


def _event(event_id: str, at: datetime, stream: str = "worker-1") -> dict[str, object]:
    return {
        "event_id": event_id,
        "tenant_id": "tenant",
        "interp_id": "interp",
        "normalizer": "test@1",
        "kind": "TOOL_INVOCATION",
        "operation": "tool.call",
        "time": {"start": at.isoformat(), "ordering_key": stream},
    }


def test_valid_monotonic_stream() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    report = validate_event_stream(
        [_event("e1", start), _event("e2", start + timedelta(seconds=1))]
    )
    assert report.valid
    assert report.total == 2


def test_missing_required_fields_are_reported() -> None:
    report = validate_event_stream([{"event_id": "e1"}])
    assert {warning.code for warning in report.warnings} == {"MISSING_FIELD"}
    assert any("tenant_id" in warning.message for warning in report.warnings)


def test_duplicate_event_id_is_reported() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    report = validate_event_stream(
        [_event("same", start), _event("same", start + timedelta(seconds=1))]
    )
    assert any(w.code == "DUPLICATE_EVENT_ID" and w.event_id == "same" for w in report.warnings)


def test_clock_skew_beyond_tolerance_is_reported() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    report = validate_event_stream(
        [_event("e1", start + timedelta(seconds=5)), _event("e2", start)]
    )
    assert any(w.code == "CLOCK_SKEW_DETECTED" and w.event_id == "e2" for w in report.warnings)


def test_small_negative_delta_within_jitter_is_accepted() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    report = validate_event_stream(
        [_event("e1", start + timedelta(milliseconds=500)), _event("e2", start)],
        jitter_tolerance_seconds=1,
    )
    assert not any(w.code == "CLOCK_SKEW_DETECTED" for w in report.warnings)


def test_streams_are_checked_independently() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    report = validate_event_stream(
        [
            _event("a1", start + timedelta(seconds=5), "stream-a"),
            _event("b1", start, "stream-b"),
        ]
    )
    assert not any(w.code == "CLOCK_SKEW_DETECTED" for w in report.warnings)


def test_invalid_timestamp_is_reported() -> None:
    event = _event("e1", datetime.now(UTC))
    event["time"] = {"start": "not-a-date", "ordering_key": "worker"}
    report = validate_event_stream([event])
    assert any(w.code == "INVALID_TIMESTAMP" for w in report.warnings)


def test_invalid_jitter_tolerance_is_rejected() -> None:
    with pytest.raises(ValueError):
        validate_event_stream([], jitter_tolerance_seconds=-1)
