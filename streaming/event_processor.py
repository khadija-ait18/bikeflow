
"""Traitement local des événements BikeFlow."""

from datetime import datetime

from streaming.schema import validate_event
from streaming.alert_rules import detect_alerts


class EventProcessor:

    def __init__(self, enable_preventive=False):
        self.enable_preventive = enable_preventive

        # Identifiants des événements déjà traités
        self.seen_event_ids = set()

        # Dernier état de chaque station par source
        self.latest_states = {}

        # Alertes générées
        self.alerts = []

        # Messages invalides
        self.invalid_events = []

        # Compteurs de suivi
        self.duplicate_count = 0
        self.late_count = 0

    def process(self, event):

        # 1. Validation du contrat
        errors = validate_event(event)

        if errors:
            self.invalid_events.append({
                "event": event,
                "errors": errors,
            })
            return "INVALID"

        # 2. Déduplication
        event_id = event["event_id"]

        if event_id in self.seen_event_ids:
            self.duplicate_count += 1
            return "DUPLICATE"

        self.seen_event_ids.add(event_id)

        # 3. Séparation des sources live et replay
        key = (
            event["source"],
            event["station_id"],
        )

        # 4. Comparaison des dates d'observation
        event_time = datetime.fromisoformat(
            event["event_time"]
        )

        previous = self.latest_states.get(key)

        if previous is not None:
            previous_time = datetime.fromisoformat(
                previous["event_time"]
            )

            if event_time < previous_time:
                self.late_count += 1
                return "LATE"

        # 5. Mise à jour du dernier état
        self.latest_states[key] = event

        # 6. Détection des alertes
        detected = detect_alerts(
            event,
            enable_preventive=self.enable_preventive,
        )

        for alert_type in detected:
            self.alerts.append({
                "event_id": event_id,
                "station_id": event["station_id"],
                "source": event["source"],
                "event_time": event["event_time"],
                "alert_type": alert_type,
                "bikes_available": event["bikes_available"],
                "docks_available": event["docks_available"],
                "capacity": event["capacity"],
            })

        return "ACCEPTED"
