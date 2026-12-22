
"""Validation du contrat Kafka station.status.v1."""

from datetime import datetime


REQUIRED_FIELDS = (
    "event_id",
    "station_id",
    "event_time",
    "ingest_time",
    "bikes_available",
    "docks_available",
    "is_installed",
    "is_renting",
    "is_returning",
    "bikes_disabled",
    "docks_disabled",
    "capacity",
    "source",
    "schema_version",
)

COUNT_FIELDS = (
    "bikes_available",
    "docks_available",
    "bikes_disabled",
    "docks_disabled",
)

BOOLEAN_FIELDS = (
    "is_installed",
    "is_renting",
    "is_returning",
)


def is_valid_utc_datetime(value):
    """Vérifie une date ISO 8601 UTC terminée par Z."""
    if not isinstance(value, str) or not value.endswith("Z"):
        return False

    try:
        datetime.fromisoformat(value[:-1] + "+00:00")
        return "T" in value
    except ValueError:
        return False


def validate_event(event):
    """Retourne la liste des erreurs de validation."""

    if not isinstance(event, dict):
        return ["Le message doit être un objet JSON"]

    errors = []

    # 1. Vérifier les champs obligatoires
    for field in REQUIRED_FIELDS:
        if field not in event:
            errors.append(f"Champ manquant : {field}")
        elif event[field] is None:
            errors.append(f"Champ nul : {field}")

    if errors:
        return errors

    # 2. Vérifier les identifiants
    for field in ("event_id", "station_id"):
        if not isinstance(event[field], str) or not event[field].strip():
            errors.append(f"{field} doit être une chaîne non vide")

    # 3. Vérifier les dates
    for field in ("event_time", "ingest_time"):
        if not is_valid_utc_datetime(event[field]):
            errors.append(f"{field} doit être une date UTC ISO 8601 avec Z")

    # 4. Vérifier les compteurs
    for field in COUNT_FIELDS:
        if type(event[field]) is not int or event[field] < 0:
            errors.append(f"{field} doit être un entier positif ou nul")

    # 5. Vérifier les indicateurs de service
    for field in BOOLEAN_FIELDS:
        if type(event[field]) is not bool:
            errors.append(f"{field} doit être un booléen")

    # 6. Vérifier la capacité
    if type(event["capacity"]) is not int or event["capacity"] <= 0:
        errors.append("capacity doit être un entier strictement positif")

    # 7. Vérifier la source
    if event["source"] not in ("live", "replay"):
        errors.append("source doit être live ou replay")

    # 8. Vérifier la version du contrat
    if type(event["schema_version"]) is not int or event["schema_version"] != 1:
        errors.append("schema_version doit être l'entier 1")

    return errors
