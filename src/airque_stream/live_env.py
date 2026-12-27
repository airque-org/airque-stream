"""The live topics must delete their data within minutes: check what the broker really has."""
from __future__ import annotations

from .config import load_config

LIVE_TOPICS = ("raw", "state", "dlq", "audit", "status")


def topic_problems(settings: dict[str, dict[str, str]]) -> list[str]:
    """What is wrong with {topic: {setting: value}}; `airque-stream live` must not start on any."""
    problems = []
    for topic, values in sorted(settings.items()):
        for name, limit in (("retention.ms", 600_000), ("segment.ms", 60_000)):
            if not 0 <= int(values.get(name, -1)) <= limit:   # -1 means unlimited
                problems.append(f"{topic}: {name}={values.get(name)}, at most {limit}")
        if values.get("cleanup.policy") != "delete":
            problems.append(f"{topic}: cleanup.policy={values.get('cleanup.policy')}, must be delete")
    return problems


def main() -> None:
    from . import kafka_io

    cfg = load_config()
    names = [cfg.topic(name) for name in LIVE_TOPICS]
    problems = topic_problems(kafka_io.topic_settings(cfg.kafka.bootstrap, names))
    if problems:
        raise SystemExit("\n".join(problems))
    print(f"topic settings ok: {', '.join(names)}")


if __name__ == "__main__":
    main()
