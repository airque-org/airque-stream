"""Rule 1: a record that cannot be read goes to the dead letter queue."""
from __future__ import annotations

import json

from pydantic import ValidationError

from ..schemas import ControlV1, DlqV1, RawV1, SourceStatusV1

REASONS = ("invalid_json", "missing_field", "invalid_value", "out_of_range")
_RANGE = {"greater_than", "greater_than_equal", "less_than", "less_than_equal"}


FUTURE_MS = 5000   # a wrong future time would make every later point of the aircraft late


def _text(value) -> str | None:
    """A string that can be written as UTF-8, else None."""
    if not isinstance(value, str):
        return None
    try:
        value.encode()
    except UnicodeEncodeError:
        return None
    return value


def identity(line: str | None) -> tuple[str | None, str | None]:
    """(run_id, event_id) as far as they can be read. Never raises."""
    try:
        data = json.loads(line)
        return _text(data.get("run_id")), _text(data.get("event_id"))
    except (ValueError, TypeError, AttributeError, RecursionError):
        return None, None


def validate(line: str | None, raw_ref: str | None = None) -> RawV1 | ControlV1 | SourceStatusV1 | DlqV1:
    """Never raises on bad input. `line` is None for an empty Kafka message."""
    raw = "" if line is None else line.encode("utf-8", "replace").decode()
    data = {}

    def dlq(reason):
        return DlqV1(run_id=_text(data.get("run_id")), event_id=_text(data.get("event_id")),
                     reason=reason, raw=raw, raw_ref=raw_ref)

    if line is None:
        return dlq("invalid_json")
    try:
        parsed = json.loads(line)
        if not isinstance(parsed, dict):
            raise ValueError("not an object")
    except (ValueError, RecursionError):
        return dlq("invalid_json")
    data = parsed
    if "control" in data:
        try:
            control = (SourceStatusV1 if data["control"] == "status" else ControlV1).model_validate(data)
            control.model_dump_json()
        except (ValueError, RecursionError):   # ValidationError is a ValueError
            return dlq("invalid_value")
        return control
    try:
        record = RawV1.model_validate(data)
        record.model_dump_json()   # a lone surrogate passes validation but cannot be written
    except ValidationError as error:
        kinds = {e["type"] for e in error.errors()}
        if "missing" in kinds:
            return dlq("missing_field")
        return dlq("out_of_range" if kinds <= _RANGE else "invalid_value")
    except (ValueError, RecursionError):
        return dlq("invalid_value")
    # A live point is compared with its source's clock: that one may run ahead of this machine.
    if record.t_ms > (record.received_ms if record.now_ms is None else record.now_ms) + FUTURE_MS:
        return dlq("out_of_range")
    point = record.point
    if not point.ground and point.alt_baro_ft is None and point.geom_alt_ft is None:
        return dlq("missing_field")   # airborne without any altitude
    return record
