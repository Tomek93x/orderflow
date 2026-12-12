"""JSON Schema snapshot of every event version (``contracts/schemas/*.json``).

The snapshot lives in the repository: a test fails when a released schema changes, which is
how a breaking change is caught before it reaches another service.
"""

import json
from pathlib import Path

from orderflow.contracts.registry import all_versions

SCHEMA_DIR = Path(__file__).with_name("schemas")


def render_schemas() -> dict[str, str]:
    out: dict[str, str] = {}
    for cls in all_versions():
        schema = cls.model_json_schema()
        schema["title"] = f"{cls.event_type} v{cls.version}"
        out[f"{cls.event_type}.v{cls.version}.json"] = json.dumps(schema, indent=2) + "\n"
    return out


def export_schemas(directory: Path = SCHEMA_DIR) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    written = []
    for name, text in render_schemas().items():
        path = directory / name
        path.write_text(text, encoding="utf-8", newline="\n")
        written.append(path)
    return written
