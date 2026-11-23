"""Kiểm tra dữ liệu mẫu trong data/sample/ khớp với JSON Schema trong schemas/.

Dùng: python tools/validate_samples.py
"""
import json
import sys
import argparse
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parent.parent
parser = argparse.ArgumentParser(description="Validate JSONL events against the repository schemas.")
parser.add_argument("--data-dir", type=Path, default=ROOT / "data" / "sample")
args = parser.parse_args()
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
    path = args.data_dir / sample
    lines = path.read_text(encoding="utf-8").splitlines()
    for n, line in enumerate(lines, 1):
        payload = json.loads(line)
        for err in validator.iter_errors(payload):
            errors += 1
            print(f"{sample}:{n}: {err.json_path}: {err.message}")
        if payload.get("farm_id") and payload.get("block_id"):
            expected_farm = payload["block_id"].rsplit("-B", 1)[0]
            if expected_farm != payload["farm_id"]:
                errors += 1
                print(f"{sample}:{n}: block_id does not belong to farm_id")
    print(f"{sample}: {len(lines)} records checked")

sys.exit(1 if errors else 0)
