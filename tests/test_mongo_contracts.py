"""Validation des contrats MongoDB BikeFlow (M4)."""
import json
import unittest
from pathlib import Path
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[1] / "contracts"
CONTRACTS = ("station_state", "alerts", "rejected_events")

def load(path):
    return json.loads(path.read_text(encoding="utf-8"))

class TestMongoContracts(unittest.TestCase):
    def validator(self, name):
        schema = load(ROOT / name / "schema.json")
        Draft202012Validator.check_schema(schema)
        return Draft202012Validator(schema, format_checker=FormatChecker())

    def test_valid(self):
        for name in CONTRACTS:
            with self.subTest(contract=name):
                self.validator(name).validate(load(ROOT / name / "valid.json"))

    def test_invalid(self):
        for name in CONTRACTS:
            with self.subTest(contract=name):
                sample = load(ROOT / name / "invalid.json")
                sample.pop("$comment", None)
                self.assertFalse(self.validator(name).is_valid(sample))

    def test_samples(self):
        for name in CONTRACTS:
            v = self.validator(name)
            lines = (ROOT / name / "sample.jsonl").read_text(encoding="utf-8").splitlines()
            self.assertTrue(any(line.strip() for line in lines))
            for i, line in enumerate(lines, 1):
                if line.strip():
                    with self.subTest(contract=name, line=i):
                        v.validate(json.loads(line))

if __name__ == "__main__":
    unittest.main()
