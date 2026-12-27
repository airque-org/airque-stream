"""Rule 1: a record that cannot be read goes to the dead letter queue."""
from __future__ import annotations

import json

from pydantic import ValidationError

from ..schemas import DlqV1, RawV1

REASONS = ("invalid_json", "missing_field", "invalid_value", "out_of_range")
_RANGE = {"greater_than", "greater_than_equal", "less_than", "less_than_equal"}


def validate(line: str) -> RawV1 | DlqV1:
    try:
        data = json.loads(line)
        if not isinstance(data, dict):
            raise ValueError("not an object")
    except ValueError:
        return DlqV1(run_id=None, event_id=None, reason="invalid_json", raw=line)

    def dlq(reason):
        run_id, event_id = data.get("run_id"), data.get("event_id")
        return DlqV1(run_id=run_id if isinstance(run_id, str) else None,
                     event_id=event_id if isinstance(event_id, str) else None, reason=reason, raw=line)

    try:
        record = RawV1.model_validate(data)
    except ValidationError as error:
        kinds = {e["type"] for e in error.errors()}
        if "missing" in kinds:
            return dlq("missing_field")
        return dlq("out_of_range" if kinds <= _RANGE else "invalid_value")
    point = record.point
    if not point.ground and point.alt_baro_ft is None and point.geom_alt_ft is None:
        return dlq("missing_field")   # airborne without any altitude
    return record
