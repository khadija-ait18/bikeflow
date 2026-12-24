
"""Règles métier des alertes BikeFlow."""

PREVENTIVE_THRESHOLD = 0.20


def detect_alerts(
    event,
    enable_preventive=False,
    threshold=PREVENTIVE_THRESHOLD,
):
    """Détecte les alertes à partir d'un événement valide."""

    alerts = []

    # Une station non installée ne déclenche aucune alerte
    if not event["is_installed"]:
        return alerts

    bikes = event["bikes_available"]
    docks = event["docks_available"]
    capacity = event["capacity"]

    bikes_ratio = bikes / capacity
    docks_ratio = docks / capacity

    # Vérification du service de location
    if event["is_renting"]:
        if bikes == 0:
            alerts.append("EMPTY")

        elif enable_preventive and bikes_ratio <= threshold:
            alerts.append("LOW_BIKES")

    # Vérification du service de retour
    if event["is_returning"]:
        if docks == 0:
            alerts.append("FULL")

        elif enable_preventive and docks_ratio <= threshold:
            alerts.append("LOW_DOCKS")

    return alerts
