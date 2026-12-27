"""Write the JSON Schemas in schemas/ from the models."""
import json
from pathlib import Path

from airque_stream.schemas import source_status_json_schema, state_json_schema

schemas = Path(__file__).resolve().parents[1] / "schemas"
for name, schema in (("state", state_json_schema()), ("source_status", source_status_json_schema())):
    target = schemas / f"{name}.v1.schema.json"
    target.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(target.name)
