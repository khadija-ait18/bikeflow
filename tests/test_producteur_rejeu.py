import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ingestion.producteur_live import publier
from replay.demo_trajet import message
from replay.producteur_rejeu import TEST, cadencer, options


def exemple(i, secondes):
    t = datetime(2026, 11, 1, tzinfo=timezone.utc) + timedelta(seconds=secondes)
    return t, message((t, str(i), "departure", "A", 10, -1), 8-i, t)


@pytest.mark.parametrize("debit,vitesse,attendu", [
    (100, None, [0, .01, .02]), (None, 10, [0, .05, 2])])
def test_rythme_et_ordre(debit, vitesse, attendu):
    t = 0
    def attendre(duree):
        nonlocal t
        t += duree

    source = [exemple(0, 0), exemple(1, .5), exemple(2, 20)]
    instants, msgs = [], []
    for msg in cadencer(source, debit, vitesse, horloge=lambda: t, pause=attendre):
        instants.append(t)
        msgs.append(msg)
        t += .002
    assert instants == pytest.approx(attendu)
    assert msgs == [m for _, m in source]
    assert msgs[0]["event_time"] == msgs[1]["event_time"]
    assert msgs[0]["event_id"] != msgs[1]["event_id"]


@pytest.mark.parametrize("args", [["--debit", "0"], ["--vitesse", "nan"],
                                  ["--mois", "202613"], ["--limite", "-1"],
                                  ["--debit", "100", "--vitesse", "2"]])
def test_options_invalides(args):
    with pytest.raises(SystemExit):
        options(args)


def test_defaut_sans_publication():
    args = options([])
    assert not args.publier and args.topic == TEST and args.debit == 100


def test_publication_bornee():
    class Kafka:
        attente = 0

        def partitions_for(self, topic):
            return {0, 1, 2}

        def send(self, topic, key, value):
            msg = json.loads(value)
            assert key == b"A" and topic == TEST and msg["source"] == "replay"
            assert msg["ingest_time"] != "2000-01-01T00:00:00Z"
            self.attente += 1
            assert self.attente <= 512
            return self

        def get(self, timeout):
            self.attente -= 1
            return SimpleNamespace(partition=2)

        def flush(self, timeout):
            pass

    kafka = Kafka()
    _, msg = exemple(0, 0)
    messages = (dict(msg, ingest_time="2000-01-01T00:00:00Z") for _ in range(600))
    assert publier(kafka, messages, TEST) == {2: 600}
    assert kafka.attente == 0


def test_topic_incomplet_aucun_envoi():
    kafka = Mock()
    kafka.partitions_for.return_value = {0, 1}
    with pytest.raises(RuntimeError, match="Trois partitions"):
        publier(kafka, [exemple(0, 0)[1]], TEST)
    kafka.send.assert_not_called()


@pytest.mark.parametrize("etape", ["send", "flush", "confirmation"])
def test_panne_puis_relance_meme_identifiant(etape):
    kafka = Mock()
    kafka.partitions_for.return_value = {0, 1, 2}
    confirmation = kafka.send.return_value.get
    confirmation.return_value.partition = 1
    operation = {"send": kafka.send, "flush": kafka.flush, "confirmation": confirmation}[etape]
    operation.side_effect = TimeoutError("panne simulée")
    with pytest.raises(TimeoutError, match="panne simulée"):
        publier(kafka, [exemple(0, 0)[1]], TEST)
    operation.side_effect = None
    assert publier(kafka, [exemple(0, 0)[1]], TEST) == {1: 1}
    avant, apres = kafka.send.call_args_list
    assert avant.kwargs["key"] == apres.kwargs["key"]
    assert json.loads(avant.kwargs["value"])["event_id"] == json.loads(apres.kwargs["value"])["event_id"]
