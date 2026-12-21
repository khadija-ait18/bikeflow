# BikeFlow — État d’une station

Contrat M1 pour le démarrage de M4 au J1. Cette révision remplace les premiers exemples à neuf champs. Topic prévu `station.status.v1`. La clé Kafka est la valeur de `station_id` en texte UTF-8 pour regrouper les événements d’une station dans une partition. La valeur est un objet JSON UTF-8 par message.

| Champ obligatoire | Type JSON | Sens |
|---|---|---|
| event_id | chaîne | Identifiant stable de l’observation, réutilisé en cas de renvoi |
| station_id | chaîne | Identifiant de station, à conserver en texte |
| event_time | chaîne UTC ISO 8601 avec Z | Heure de l’observation réelle ou simulée |
| ingest_time | chaîne UTC ISO 8601 avec Z | Heure de prise en charge par le producteur |
| bikes_available | entier ≥ 0 | Vélos disponibles |
| docks_available | entier ≥ 0 | Places disponibles |
| is_installed | booléen | Station installée |
| is_renting | booléen | Location autorisée |
| is_returning | booléen | Retour autorisé |
| bikes_disabled | entier ≥ 0 | Vélos indisponibles |
| docks_disabled | entier ≥ 0 | Emplacements indisponibles |
| capacity | entier > 0 | Capacité de la station |
| source | chaîne | `live` ou `replay` |
| schema_version | entier | 1 |

## Conversion et alertes

Les 14 champs sont obligatoires. M1 convertit les indicateurs GBFS 0 et 1 en booléens JSON `false` et `true`. Les compteurs GBFS `num_bikes_disabled` et `num_docks_disabled` perdent le préfixe `num_`, comme les deux compteurs de disponibilité. Ne pas déduire la capacité de ces compteurs. En direct, isoler une valeur absente ou invalide sans la remplacer par zéro. En rejeu, si le scénario ne précise rien, simuler une station installée, ouverte dans les deux sens et sans équipement indisponible.

| Alerte | Conditions cumulatives |
|---|---|
| Vide | `is_installed && is_renting && bikes_available == 0` |
| Pleine | `is_installed && is_returning && docks_available == 0` |

Conserver les états fermés pour le dashboard. Une fermeture bloque l’alerte correspondante. Une station non installée ne déclenche aucune des deux alertes.

Isoler les messages incomplets ou contenant un champ obligatoire nul. Dédupliquer par `event_id`. Conserver le dernier état par couple (`source`, `station_id`) selon `event_time`. Les identifiants du fichier sont fictifs. Leur construction définitive reste à valider, notamment pour plusieurs mouvements à la même seconde.

## Test local sans Kafka

Lire `station.status.v1.test.jsonl` ligne par ligne dans l’ordre du fichier. Toutes les données sont fictives, y compris celles étiquetées `live`. Pour les tests de fraîcheur, prendre 09:08 UTC le 21 décembre 2026 comme heure de référence.

| Ligne | Résultat attendu |
|---|---|
| 1 | TEST-A en fonctionnement normal, 8 vélos |
| 2 | TEST-A vide, 0 vélo |
| 3 | TEST-B pleine, 0 place |
| 4 | Doublon exact de la ligne 2, aucune alerte supplémentaire |
| 5 | Observation arrivée en retard, TEST-A reste vide en direct |
| 6 | TEST-A en simulation, 12 vélos, sans modifier le direct |
| 7 | JSON lisible mais invalide pour le contrat, capacité absente, à isoler |
| 8 | TEST-D fermée aux locations et retours, 20 vélos indisponibles, aucune alerte |
| 9 | TEST-E non installée, aucune alerte même si les indicateurs de service restent actifs |
| 10 | TEST-F ouverte à la location uniquement, aucune alerte pleine malgré zéro place |
| 11 | TEST-G ouverte aux retours uniquement, aucune alerte vide malgré zéro vélo |

Après traitement, on attend sept états distincts et deux alertes uniques de rupture si les seuils retenus sont zéro vélo et zéro place. La fenêtre de retard et les seuils préventifs restent à convenir.
