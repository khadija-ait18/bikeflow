# Rejeu local Citi Bike — J2, M1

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
