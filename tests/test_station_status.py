"""Tests du contrat station.status.v1 sans broker Kafka."""
import json
from datetime import datetime
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[1] / "contracts"
DIR = ROOT / "station.status.v1"
SCHEMA = json.loads((DIR / "schema.json").read_bytes())
VALID = json.loads((DIR / "valid.json").read_bytes())
FORMATS = FormatChecker()


@FORMATS.checks("date-time", raises=ValueError)
def date_utc(valeur):
    # Valider aussi les jours du calendrier sans dépendance optionnelle.
    if isinstance(valeur, str):
        datetime.strptime(valeur, "%Y-%m-%dT%H:%M:%SZ")
    return True


validator = Draft202012Validator(SCHEMA, format_checker=FORMATS)


def test_schema_et_exemples():
    Draft202012Validator.check_schema(SCHEMA)
    assert len(VALID) == 14
    assert set(VALID) == set(SCHEMA["required"]) == set(SCHEMA["properties"])
    validator.validate(VALID)
    invalid = json.loads((DIR / "invalid.json").read_bytes())
    assert set(VALID) - set(invalid) == {"capacity"}
    assert [e.validator for e in validator.iter_errors(invalid)] == ["required"]


def test_compatibilite_m4():
    def lignes(f):
        return [json.loads(r) for r in f.read_bytes().splitlines()]

    messages = lignes(ROOT / "station.status.v1.test.jsonl")
    assert len(messages) == 11
    assert messages[0] == VALID
    assert messages[6] == json.loads((DIR / "invalid.json").read_bytes())
    assert messages[1] == messages[3]
    assert [i for i, m in enumerate(messages, 1) if not validator.is_valid(m)] == [7]
    assert lignes(DIR / "sample.jsonl") == messages[:6] + messages[7:]


@pytest.mark.parametrize("champ", VALID)
def test_obligatoire_et_non_nul(champ):
    assert not validator.is_valid({k: v for k, v in VALID.items() if k != champ})
    assert not validator.is_valid({**VALID, champ: None})


@pytest.mark.parametrize("champ,valeur", [
    ("event_id", "a" * 63), ("event_id", "A" * 64), ("station_id", "  "),
    ("station_id", 12), ("event_time", "2025-02-30T12:00:00Z"),
    ("ingest_time", "2025-01-01T12:00:00+00:00"), ("capacity", 0),
    ("source", "test"), ("schema_version", 2), ("inconnu", 1),
    ("bikes_available", -1), ("docks_available", 1.5),
    ("bikes_disabled", False), ("docks_disabled", -1),
    ("is_installed", 1), ("is_renting", 0), ("is_returning", "true"),
])
def test_valeurs_invalides(champ, valeur):
    assert not validator.is_valid({**VALID, champ: valeur})
