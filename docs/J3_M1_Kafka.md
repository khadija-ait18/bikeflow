# BikeFlow — J3, producteurs Kafka M1

## Démonstration locale dans PowerShell

Depuis la racine du dépôt `bikeflow`, utiliser l'environnement Python du projet avec les dépendances de `requirements.txt`, Docker Desktop et le fichier local `.env` configuré selon `docs/infra.md`. Ne pas publier ce fichier. Le script Windows attend le port 9092. Si Kafka fonctionne déjà sur 127.0.0.1:9092, passer la première commande.

```powershell
.\scripts\demarrer_kafka_m1.ps1
docker exec bikeflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic station.status.v1 --partitions 3 --replication-factor 1
docker exec bikeflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic station.status.v1
```

La clé UTF-8 `station_id` regroupe les événements d'une station dans une partition. Les trois partitions reprennent la configuration locale et permettent une lecture parallèle. Avec un seul broker, le facteur de réplication est 1. Voir `docs/architecture.md` et `contracts/station.status.v1.md`.

### Direct et preuve de consommation

Dans un premier terminal, démarrer le lecteur avant de publier. Sans `--from-beginning`, il attend les nouveaux messages. Laisser le temps au lecteur de se connecter.

```powershell
docker exec bikeflow-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic station.status.v1 --property print.key=true --property print.partition=true --property print.offset=true --max-messages 3
```

Dans un second terminal, la première commande contrôle un lot sans publier. La seconde publie trois lots avec une pause de 60 secondes entre la fin d'un lot et le début du suivant.

```powershell
python -m ingestion.producteur_live
python -m ingestion.producteur_live --publier --cycles 3
```

Conserver une capture des confirmations et des trois messages lus. Vérifier que la clé correspond à `station_id`, que `source` vaut `live` et que les deux dates UTC sont présentes. Le producteur effectue jusqu'à trois tentatives de collecte en cas d'erreur HTTP ou réseau gérée par requests. Le terminal affiche les rejets et les confirmations par partition.

### Rejeu isolé

Si les CSV de novembre 2026 sont absents, lancer `python scripts/download_trips.py 202611` puis `python scripts/verify_trips.py 202611`. Voir le [guide du rejeu](../replay/README.md). Utiliser le topic de test pour séparer la démonstration du direct.

```powershell
docker exec bikeflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic bikeflow.m1.replay.test.v1 --partitions 3 --replication-factor 1
python -m replay.producteur_rejeu --mois 202611 --limite 1000 --publier --debit 100
python -m pytest -q tests/test_producteur_rejeu.py tests/test_producteur_live.py tests/test_rejeu_m1.py tests/test_station_status.py
```

Pour suivre l'horloge historique, remplacer `--debit 100` par `--vitesse 3600`. Une heure historique dure alors une seconde réelle. La limite porte sur les lignes avant tri.

## Démonstration Kafka–Spark à réaliser avec M4

1. Travailler sur la même instance Kafka. Python sur l'hôte utilise `127.0.0.1:9092`. Spark sur le réseau Docker de BikeFlow utilise `kafka:29092`. Deux instances locales sur deux ordinateurs ne partagent pas leurs messages.
2. Créer le topic de test avec la commande ci-dessus. Avant de publier, M4 configure son lecteur Spark sur `bikeflow.m1.replay.test.v1`, avec un nouveau répertoire de checkpoint et `startingOffsets=latest`. Attendre que Spark ait initialisé ses offsets. Isoler les sorties de démonstration du direct.
3. M1 relève les offsets avec la commande ci-dessous, lance le rejeu de 1 000 lignes à 100 messages/s, puis relève les offsets finaux. Pendant cet essai, un seul producteur écrit sur ce topic.

```powershell
docker exec bikeflow-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic bikeflow.m1.replay.test.v1 --time latest
```

4. Pour chaque partition, soustraire l'offset initial de l'offset final. Comparer la somme aux confirmations du producteur et au nombre de messages bruts lus par Spark avant filtrage. Sur le jeu testé, le total attendu est de 1 944. Vérifier la clé, la source `replay`, le schéma et les éventuels rejets. Conserver les captures des deux terminaux et du bilan Spark.
5. Vérifier ensemble les événements de même seconde et les renvois. Proposition à valider avec M4 : séparément du direct, dédupliquer par `event_id`, puis départager les états d'une même station ayant le même `event_time` par offset dans sa partition. Mesurer la fraîcheur sur l'horloge simulée. Un nouvel envoi de ce lot couvre près de quinze jours historiques et peut dépasser la fenêtre de déduplication Spark.

## Mesures des essais locaux J3

- Direct — 7 455 publications en trois cycles, 6 481 identifiants distincts et 974 répétitions. Sur chaque cycle, 24 capacités et 12 dates invalides ont été rejetées parmi 2 521 états.
- Rejeu — 1 944 messages à 99,9 messages/s puis 19 600 à 499,6 messages/s. Ces mesures concernent le producteur et les confirmations Kafka.
- Coupure contrôlée — après cinq secondes d'arrêt du broker, 1 944 messages relus et 1 944 identifiants distincts. Ordre et contenu vérifiés pour 917 stations. Le producteur est resté actif.
- Tests ciblés — 63 réussites. La consommation Kafka a été vérifiée localement. La validation avec Spark et MongoDB reste à réaliser avec M4.
