"""Kiểm tra dữ liệu mẫu trong data/sample/ khớp với JSON Schema trong schemas/.

Dùng: python tools/validate_samples.py
"""
import json
import sys
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parent.parent
PAIRS = {
    "soil-readings.jsonl": "soil-reading.v1.schema.json",
    "weather-readings.jsonl": "weather-reading.v1.schema.json",
    "farm-activities.jsonl": "farm-activity.v1.schema.json",
}

errors = 0
for sample, schema_file in PAIRS.items():
    schema = json.loads((ROOT / "schemas" / schema_file).read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    lines = (ROOT / "data" / "sample" / sample).read_text(encoding="utf-8").splitlines()
    for n, line in enumerate(lines, 1):
        for err in validator.iter_errors(json.loads(line)):
            errors += 1
            print(f"{sample}:{n}: {err.json_path}: {err.message}")
    print(f"{sample}: {len(lines)} records checked")

sys.exit(1 if errors else 0)
