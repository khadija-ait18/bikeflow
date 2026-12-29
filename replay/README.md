# Rejeu Citi Bike — M1

## J3 — Producteur Kafka

Depuis la racine du dépôt, avec le mapping M2 versionné et les CSV dans
`data/raw/trips/202611/csv`, commencer par un contrôle sans attente et sans envoi.
Les options `--mois AAAAMM` et `--data-dir CHEMIN` permettent de changer de jeu de données.
La racine par défaut suit `BIKEFLOW_DATA_DIR` ou, à défaut, le dossier `data` du dépôt.

```powershell
python -m replay.producteur_rejeu --limite 1000
python -m pytest -q tests/test_producteur_rejeu.py tests/test_producteur_live.py tests/test_rejeu_m1.py tests/test_station_status.py
```

Avec le broker local sur 127.0.0.1:9092, créer le topic de test s'il manque, puis publier.

```powershell
docker exec bikeflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic bikeflow.m1.replay.test.v1 --partitions 3 --replication-factor 1
python -m replay.producteur_rejeu --publier --limite 1000 --debit 100
```

- La limite porte sur les premières lignes CSV avant le tri global SQLite. Elles peuvent couvrir des jours éloignés.
- `--debit 100` cible 100 messages/s en moyenne. Pour conserver les intervalles historiques, remplacer cette option par `--vitesse 3600` (une heure historique par seconde réelle). Les pauses historiques sont aussi accélérées. Le débit mesuré inclut les confirmations et exclut le tri.
- L'horloge simulée suit les mouvements historiques UTC. Le tri conserve les microsecondes, puis départage par trajet et action. Le JSON garde `event_time` à la seconde et `ingest_time` à l'envoi. Un renvoi conserve son `event_id`. Au maximum 512 confirmations sont en attente.
- Pour le test commun, ajouter `--topic station.status.v1` après coordination avec M4. Séparer les sources avant le watermark. Proposition à valider avec M4 pour une session de rejeu isolée : suivre le maximum des heures historiques traitées, dédupliquer par `event_id` et départager les observations de même seconde pour une station par offset croissant dans sa partition. Les offsets de partitions différentes ne sont pas comparables. Une nouvelle exécution republie les événements, sans réinitialiser Spark ni MongoDB.

Sur le premier essai local de novembre 2026, 972 trajets sur 1 000 ont abouti.
Kafka a confirmé 1 944 messages en 19,45 s (99,9 messages/s). La relecture des trois partitions
a retrouvé le même ordre et le même contenu par station pour 917 stations, hors `ingest_time`.
Cet essai ne mesure pas la latence Spark ou MongoDB.

Avec `--limite 10000 --debit 500`, 9 800 trajets ont abouti. Le simulateur a écarté
113 capacités invalides, 80 stations absentes ou ambiguës, 3 identifiants ou durées
invalides et 4 départs impossibles. Kafka a confirmé 19 600 messages en 39,23 s
(499,6 messages/s), répartis entre les partitions 0, 1 et 2 (6 425, 6 399 et 6 776).
Ces deux essais à des volumes différents vérifient le réglage du débit moyen.
Ils ne déterminent pas le débit maximal.

### En cas d'interruption

Les tests sans broker simulent un topic incomplet et des délais dépassés à l'envoi,
au vidage du tampon ou à la confirmation. Le programme signale l'erreur. Kafka peut
déjà avoir enregistré une partie du lot. Relancer la même commande avec les mêmes
entrées recommence au début et reproduit les mêmes identifiants. La déduplication
côté consommateur reste à vérifier avec M4, notamment au-delà du watermark.

### Essai local avec arrêt du broker

Sur le topic de test, le producteur a rejoué les 1 000 premières lignes de novembre
2026 à une cible de 100 messages/s. Après les 100 premiers envois et un `flush`,
le test a arrêté le conteneur Kafka, poursuivi les appels d'envoi pendant la coupure
et redémarré le même conteneur après cinq secondes d'arrêt. Le processus Python est
resté actif. Il a obtenu 1 944 confirmations en 23,48 s, sans relance manuelle.

| Partition | Offset de début inclus | Offset de fin exclu | Messages |
|---|---:|---:|---:|
| 0 | 7 077 | 7 729 | 652 |
| 1 | 7 033 | 7 667 | 634 |
| 2 | 7 434 | 8 092 | 658 |

La relecture de ces seules plages a donné 1 944 identifiants distincts et le contenu
attendu dans l'ordre par station pour 917 stations. Le conteneur est redevenu sain
et les offsets du direct sont restés inchangés. Cet essai couvre une coupure courte
avec arrêt contrôlé du broker. Il ne couvre ni la perte du processus producteur,
ni une panne dépassant les délais Kafka, ni la reprise côté Spark.

## J2 — Simulateur local

Ce test transforme des trajets historiques en états de stations au format [station.status.v1](../contracts/station.status.v1/README.md). Les messages sont contrôlés en mémoire puis libérés. Aucun envoi Kafka, aucun fichier de messages et aucune écriture MongoDB. La publication à débit réglable relève du J3.

## Reproduire les contrôles

Depuis la racine du dépôt, avec Python 3.11, pytest, jsonschema et une base de fuseaux horaires IANA (paquet tzdata sous Windows). Utiliser un relevé GBFS daté pour reproduire les résultats. Adapter le chemin si besoin.

```powershell
$reference = "../data/raw/20261221T131655_554825Z/station_information.json"
python scripts/verify_trips.py 202611
python replay/verifier_stations.py data/raw/trips/202611 $reference
python replay/demo_trajet.py $reference
python replay/demo_rejeu.py $reference --limite 100000
python -m pytest -q tests/test_rejeu_m1.py tests/test_station_status.py
```

Les entrées attendues sont le manifeste, le ZIP et les CSV extraits par `python scripts/download_trips.py 202611` sous `data/raw/trips/202611`. Le contrôle du manifeste compare tailles, empreintes SHA-256 et nombres de lignes. Il vérifie la cohérence locale des fichiers. Le manifeste provient du téléchargement lui-même.

Pour exécuter le mois entier avec jsonschema, utiliser `python -m replay.mesurer_mois $reference`. Pour reproduire la mesure accélérée, installer le validateur facultatif dans l'environnement virtuel et ajouter le paramètre suivant.

```powershell
python -m pip install jsonschema-rs==0.67.0
python -m replay.mesurer_mois $reference --rapide
```

## Hypothèses et limites

- Les codes historiques doivent correspondre exactement à un seul `short_name` GBFS. Les deux capacités doivent être positives. Les capacités de décembre servent d'approximation pour novembre.
- Les dates locales suivent la convention Silver de M2. En cas d'heure répétée, retenir le premier passage sauf si le second est nécessaire pour rétablir la chronologie de l'arrivée. Deux heures locales ambiguës ne permettent pas toujours de connaître les instants réels.
- SQLite conserve le premier trajet valide par identifiant et trie les mouvements de tous les fichiers en UTC, puis par identifiant à heure égale. La base temporaire est supprimée à la fin. La RAM sert notamment au cache, aux stocks et aux trajets en cours.
- Le stock initial vaut la moitié de la capacité, arrondie vers le bas. Un départ impossible supprime aussi le retour associé. Un retour impossible laisse le vélo hors station jusqu'à la fin du scénario. Aucun rééquilibrage ni redirection ne compense ces pertes. Les ruptures simulées ne mesurent donc pas les ruptures réelles.
- Chaque trajet terminé produit deux messages. Chaque retour impossible produit seulement le message de départ. Le nombre de vélos encore en route et celui des retours impossibles décrivent les mêmes cas.
- Le temps mesuré couvre la lecture, le tri, la simulation et la validation. Il exclut le téléchargement, le contrôle préalable du manifeste et la construction du validateur. Le pic résident concerne le processus Python. Le débit moyen ne représente pas celui de Kafka.

## Résultats du rejeu de novembre 2026

Mesure du 25 décembre 2026 avec Python 3.11 sous Windows, jsonschema-rs 0.67.0 et le relevé GBFS `20261221T131655_554825Z`. Les catégories suivantes sont exclusives. Pour chaque trajet écarté, seul le premier motif rencontré est compté.

| Sort du trajet | Nombre |
|---|---:|
| Identifiant ou durée invalide | 824 |
| Station absente ou ambiguë | 33 063 |
| Capacité invalide | 34 344 |
| Départ impossible | 158 450 |
| Départ effectué, retour impossible | 13 457 |
| Trajet terminé | 3 489 580 |
| **Total lu** | **3 729 718** |

Les 3 489 580 trajets terminés produisent 6 979 160 messages. Les 13 457 départs sans retour portent le total à **6 992 617 messages validés**. Aucun message n'a été publié dans Kafka.

Le traitement a duré 502,76 s, soit 13 908,4 messages par seconde en moyenne. Le pic de mémoire résidente du processus a atteint 56,91 Mio. Ces mesures décrivent une exécution locale unique.
