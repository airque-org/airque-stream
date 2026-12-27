"""`airque-stream demo`: the rules on the synthetic sample, checked against its known counts.

No Kafka, no network, no key and no files: the settings are those of configs/eddf-synthetic.yaml.
"""
from __future__ import annotations

import textwrap
from collections import Counter
from itertools import zip_longest

from .adapters import synthetic
from .config import Airport, Circle, Config, Source
from .local import stream_local
from .schemas import DlqV1


def demo_config() -> Config:
    return Config(config_version=1, source=Source(kind="synthetic"), airport=Airport(
        icao="EDDF", timezone="Europe/Berlin",
        ground=Circle(lat=50.0333, lon=8.5706, radius_m=5000),
        air=Circle(lat=50.027615, lon=8.545555, radius_m=30000)))


def run_demo() -> bool:
    """Print the accounts, the drops and one state; True if every count is the expected one."""
    dropped, cfg = [], demo_config()
    states = list(stream_local(cfg, on_drop=dropped.append))
    raw = sum(1 for _ in synthetic.records())
    dlq = Counter(d.reason for d in dropped if isinstance(d, DlqV1))
    audit = Counter(d.reason for d in dropped if not isinstance(d, DlqV1))
    print(f"{raw} input records = {len(states)} states + {dlq.total()} dead letters + {audit.total()} audit drops\n")

    def column(title, counts):
        return [title] + [f"  {reason:<20}{n:>3}" for reason, n in counts.most_common()]

    for left, right in zip_longest(column("dead letter (unreadable or late)", dlq),
                                   column("audit (dropped on purpose)", audit), fillvalue=""):
        print(f"{left:<36}{right}".rstrip())
    if states:
        # Wrapped at spaces between fields only, so it stays valid JSON.
        line = states[0].model_dump_json().replace(',"', ', "')
        print("\none StateV1 record:")
        print(textwrap.fill(line, 96, break_long_words=False, break_on_hyphens=False))

    passed = (raw == synthetic.EXPECTED_RAW == len(states) + len(dropped)
              and len(states) == synthetic.EXPECTED_STATES and dlq + audit == synthetic.EXPECTED_REASONS)
    print("\nPASS: every input record is accounted for, with the expected counts" if passed else
          f"\nFAIL: expected {synthetic.EXPECTED_RAW} records, {synthetic.EXPECTED_STATES} states and "
          f"these drops: {synthetic.EXPECTED_REASONS}")
    return passed
