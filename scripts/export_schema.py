"""Write schemas/state.v1.schema.json from the StateV1 model."""
import json
from pathlib import Path

from airque_stream.schemas import state_json_schema

target = Path(__file__).resolve().parents[1] / "schemas" / "state.v1.schema.json"
target.write_text(json.dumps(state_json_schema(), indent=2) + "\n", encoding="utf-8", newline="\n")
print(target.name)
