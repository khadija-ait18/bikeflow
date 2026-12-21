
"""Tests automatisés du traitement local BikeFlow."""

import json
import unittest
from pathlib import Path

from streaming.schema import validate_event
from streaming.alert_rules import detect_alerts
from streaming.event_processor import EventProcessor


ROOT = Path(__file__).resolve().parents[2]

TEST_FILE = (
    ROOT / "contracts" / "station.status.v1.test.jsonl"
)


class TestBikeFlow(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        with TEST_FILE.open(encoding="utf-8") as file:
            cls.events = [
                json.loads(line)
                for line in file
                if line.strip()
            ]

    def setUp(self):
        self.processor = EventProcessor()

    def process_all(self):
        return [
            self.processor.process(event)
            for event in self.events
        ]

    # Validation du contrat

    def test_valid_messages(self):
        valid = [
            event for event in self.events
            if not validate_event(event)
        ]
        self.assertEqual(len(valid), 10)

    def test_missing_capacity(self):
        errors = validate_event(self.events[6])
        self.assertIn("Champ manquant : capacity", errors)

    # Traitement des événements

    def test_processing_statuses(self):
        expected = [
            "ACCEPTED",
            "ACCEPTED",
            "ACCEPTED",
            "DUPLICATE",
            "LATE",
            "ACCEPTED",
            "INVALID",
            "ACCEPTED",
            "ACCEPTED",
            "ACCEPTED",
            "ACCEPTED",
        ]

        self.assertEqual(self.process_all(), expected)

    def test_latest_states(self):
        self.process_all()
        self.assertEqual(
            len(self.processor.latest_states), 7
        )

    def test_unique_alerts(self):
        self.process_all()

        alerts = [
            alert["alert_type"]
            for alert in self.processor.alerts
        ]

        self.assertCountEqual(alerts, ["EMPTY", "FULL"])

    def test_duplicate_count(self):
        self.process_all()
        self.assertEqual(
            self.processor.duplicate_count, 1
        )

    def test_late_event(self):
        self.process_all()

        state = self.processor.latest_states[
            ("live", "TEST-A")
        ]

        self.assertEqual(state["bikes_available"], 0)
        self.assertEqual(self.processor.late_count, 1)

    def test_live_replay_separation(self):
        self.process_all()

        live = self.processor.latest_states[
            ("live", "TEST-A")
        ]

        replay = self.processor.latest_states[
            ("replay", "TEST-A")
        ]

        self.assertEqual(live["bikes_available"], 0)
        self.assertEqual(replay["bikes_available"], 12)

    def test_invalid_event_isolation(self):
        self.process_all()
        self.assertEqual(
            len(self.processor.invalid_events), 1
        )

    # Alertes préventives à 20 %

    def make_station(self, bikes, docks):
        event = self.events[0].copy()

        event.update({
            "capacity": 20,
            "bikes_available": bikes,
            "docks_available": docks,
            "bikes_disabled": 0,
            "docks_disabled": 0,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
        })

        return event

    def test_low_bikes(self):
        event = self.make_station(3, 17)

        self.assertEqual(
            detect_alerts(event, enable_preventive=True),
            ["LOW_BIKES"],
        )

    def test_low_docks(self):
        event = self.make_station(17, 3)

        self.assertEqual(
            detect_alerts(event, enable_preventive=True),
            ["LOW_DOCKS"],
        )

    def test_threshold_exactly_20_percent(self):
        event = self.make_station(4, 16)

        self.assertEqual(
            detect_alerts(event, enable_preventive=True),
            ["LOW_BIKES"],
        )

    def test_above_threshold(self):
        event = self.make_station(5, 15)

        self.assertEqual(
            detect_alerts(event, enable_preventive=True),
            [],
        )

    def test_critical_priority(self):
        event = self.make_station(0, 20)

        self.assertEqual(
            detect_alerts(event, enable_preventive=True),
            ["EMPTY"],
        )

    def test_closed_station(self):
        event = self.make_station(2, 18)
        event["is_renting"] = False
        event["is_returning"] = False

        self.assertEqual(
            detect_alerts(event, enable_preventive=True),
            [],
        )

    def test_preventive_disabled(self):
        event = self.make_station(3, 17)

        self.assertEqual(
            detect_alerts(event, enable_preventive=False),
            [],
        )


if __name__ == "__main__":
    unittest.main()
