"""Test local de bout en bout sur un topic réservé à M1."""
import json
from contextlib import closing
from pathlib import Path

from jsonschema import Draft202012Validator
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

DOSSIER = Path(__file__).resolve().parents[1] / "contracts/station.status.v1"
TOPIC = "bikeflow.m1.test.v1"
BROKER = "127.0.0.1:9092"


def main():
    message = json.loads((DOSSIER / "valid.json").read_bytes())
    schema = json.loads((DOSSIER / "schema.json").read_bytes())
    Draft202012Validator(schema).validate(message)
    cle = message["station_id"].encode("utf-8")
    valeur = json.dumps(message, ensure_ascii=False).encode("utf-8")
    with closing(KafkaAdminClient(bootstrap_servers=BROKER)) as admin:
        try:
            admin.create_topics([NewTopic(TOPIC, 1, 1)])
        except TopicAlreadyExistsError:
            pass

    with closing(KafkaProducer(bootstrap_servers=BROKER, acks="all")) as producteur:
        recu = producteur.send(TOPIC, key=cle, value=valeur).get(timeout=20)
        print(f"Envoi OK : {TOPIC}, partition {recu.partition}, offset {recu.offset}")

    with closing(KafkaConsumer(bootstrap_servers=BROKER, group_id=None,
                               enable_auto_commit=False, consumer_timeout_ms=15000)) as lecteur:
        partition = TopicPartition(TOPIC, recu.partition)
        lecteur.assign([partition])
        lecteur.seek(partition, recu.offset)
        ligne = next(lecteur, None)
        if ligne is None or ligne.offset != recu.offset or ligne.key != cle or ligne.value != valeur:
            raise RuntimeError("Message absent ou différent du message envoyé")
        print(f"Lecture OK : {message['station_id']}, {len(message)} champs, contenu identique")


if __name__ == "__main__":
    main()
