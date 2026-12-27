"""Rule 2: drop every aircraft that cannot be shown to be an airline operation.

The ten aircraft rules and the type tables are copied from the Airport Operations Twin
(tools/adsblol_adapter.py, commit 6582f8434622482d7e0091b372576293e2c66773), same author.
They fail closed; the first matching rule counts:
  1 non_icao_address   address starts with "~" (anonymised / non-ICAO)
  2 military           readsb dbFlags bit 1, or a state / air force callsign prefix
  3 interesting        dbFlags bit 2
  4 pia                dbFlags bit 4 (Privacy ICAO Address)
  5 ladd               dbFlags bit 8 (Limiting Aircraft Data Displayed)
  6 vehicle            emitter category C*, or a vehicle / tower type code
  7 helicopter         emitter category A7 or a helicopter type code
  8 unknown_type       no ICAO type code
  9 non_airline_type   type outside CLASSES (general aviation, business jets, gliders, ...)
 10 no_airline_callsign no callsign of the form AAA1.. (private or suppressed identity)
This package adds one rule about the single point: tisb (position relayed by TIS-B).

Filtering and pseudonyms lower the privacy risk. They are not a legal compliance statement.
"""
from __future__ import annotations

import re

from ..schemas import RawV1

CLASSES = {
    "narrowbody": "A318 A319 A320 A321 A19N A20N A21N B712 B732 B733 B734 B735 B736 B737 B738 "
    "B739 B37M B38M B39M B3XM B752 B753 BCS1 BCS3 C919",
    "widebody": "A306 A30B A310 A332 A333 A337 A338 A339 A342 A343 A345 A346 A359 A35K A388 B742 "
    "B744 B748 B762 B763 B764 B772 B77L B773 B77W B778 B779 B788 B789 B78X MD11 IL96",
    "regional_jet": "E135 E145 E170 E75L E75S E190 E195 E290 E295 CRJ2 CRJ7 CRJ9 CRJX BA46 RJ70 "
    "RJ85 RJ1H F70 F100 SU95 AJ27",
    "turboprop": "AT43 AT45 AT46 AT72 AT73 AT75 AT76 DH8A DH8B DH8C DH8D SF34 SB20 D328",
}
CLASS_OF = {code: name for name, codes in CLASSES.items() for code in codes.split()}
HELICOPTERS = set("A109 A119 A139 A169 A189 AS32 AS50 AS55 AS65 B06 B407 B412 B429 B505 EC20 EC25 "
                  "EC30 EC35 EC45 EC55 EC75 H47 H60 MI8 R22 R44 R66 S61 S76 S92".split())
VEHICLES = {"GND", "SERV", "EMER", "TWR"}
STATE_PREFIXES = {"GAF", "GAM", "RCH", "RRR", "CNV", "CTM", "IAM", "BAF", "NAF", "PLF", "HUF", "SUI"}
AIRLINE_CALLSIGN = re.compile(r"[A-Z]{3}[0-9][A-Z0-9]{0,4}")
AIRCRAFT_REASONS = ("non_icao_address", "military", "interesting", "pia", "ladd", "vehicle", "helicopter",
                    "unknown_type", "non_airline_type", "no_airline_callsign")
REASONS = AIRCRAFT_REASONS + ("tisb",)


def aircraft_exclusion(icao, type_code, flags, category, callsigns) -> str | None:
    """The first aircraft rule that drops it, or None."""
    flags = flags or 0
    if icao.startswith("~"):
        return "non_icao_address"
    if flags & 1 or any(c[:3] in STATE_PREFIXES for c in callsigns):
        return "military"
    for bit, name in ((2, "interesting"), (4, "pia"), (8, "ladd")):
        if flags & bit:
            return name
    if (category or "").startswith("C") or type_code in VEHICLES:
        return "vehicle"
    if category == "A7" or type_code in HELICOPTERS:
        return "helicopter"
    if not type_code:
        return "unknown_type"
    if type_code not in CLASS_OF:
        return "non_airline_type"
    if not any(AIRLINE_CALLSIGN.fullmatch(c) for c in callsigns):
        return "no_airline_callsign"
    return None


def exclusion_reason(record: RawV1) -> str | None:
    meta = record.meta
    # Placeholder callsigns ("@@@@@@@@", "00000000") identify nothing.
    callsigns = [c for c in (s.strip() for s in meta.callsigns) if c and c.isalnum() and c.strip("0")]
    reason = aircraft_exclusion(record.icao24, meta.type_code, meta.db_flags, meta.category, callsigns)
    if reason:
        return reason
    if (record.point.position_source or "").lower().startswith("tisb"):
        return "tisb"
    return None
