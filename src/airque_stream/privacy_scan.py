"""Search public output for any real identity present in the raw input.

The token rules follow the Airport Operations Twin replay privacy check: an identifier is a whole
run of letters, digits, "-" or "~", and no token may look like a 6-digit hex address.
"""
from __future__ import annotations

import json
import re

ANON_ID = re.compile(r"[A-Z]{4}-[0-9]{8}-A[0-9]{12}")
HEX6 = re.compile(r"~?[0-9a-f]{6}", re.IGNORECASE)


def identifiers(raw_lines) -> dict[str, set[str]]:
    """Lower-case identifier sets of every aircraft in the raw input, dropped ones included."""
    found = {"icao24": set(), "callsign": set(), "registration": set()}
    for line in raw_lines:
        try:
            record = json.loads(line)
            icao, meta = record["icao24"], record["meta"]
            callsigns, registration = meta.get("callsigns") or [], meta.get("registration") or ""
            icao, registration = icao.lower(), registration.lower()
            callsigns = [callsign.strip() for callsign in callsigns]
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            continue
        found["icao24"].update({icao, icao.lstrip("~")})
        for value in callsigns:
            if len(value) >= 4 and value.isalnum() and value.strip("0"):
                found["callsign"].add(value.lower())
        if len(registration) >= 4:
            found["registration"].update({registration, registration.replace("-", "")})
    return found


def _strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _strings(item)


def tokens(public_records) -> set[str]:
    """The lower-case tokens of public records."""
    found = set()
    for record in public_records:
        for value in _strings(record):
            # The pseudonym's own tail must not be compared with registrations or addresses.
            found.update(t.lower() for t in re.findall(r"[A-Za-z0-9~-]+", ANON_ID.sub(" ", value)))
    return found | {part for t in found for part in t.split("-")}


def count(identities: dict[str, set[str]], public_tokens: set[str]) -> dict[str, int]:
    """Count of leaked identifiers per kind. Real values are never returned or printed."""
    found = {kind: len(values & public_tokens) for kind, values in identities.items()}
    found["hex6_shaped_tokens"] = sum(bool(HEX6.fullmatch(t)) for t in public_tokens)
    return found


def leaks(raw_lines, public_records) -> dict[str, int]:
    return count(identifiers(raw_lines), tokens(public_records))
