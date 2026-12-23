# BikeFlow — État d’une station

M1 publie un objet JSON UTF-8 par observation dans le topic `station.status.v1`. M4 consomme les états et M2 peut les archiver en Bronze. La clé Kafka est `station_id` en texte UTF-8 afin de regrouper les observations d’une station dans la même partition. La collecte des états est prévue toutes les 60 secondes en direct. Le débit du rejeu est réglable.

Le [contrat détaillé](../station.status.v1.md) décrit les 14 champs, le calcul de `event_id` et les règles métier. Le [schéma JSON 2020-12](schema.json) impose ces 14 champs sans valeurs nulles ni champs supplémentaires. Les compteurs sont des entiers positifs ou nuls et la capacité est strictement positive. Les indicateurs de service sont des booléens JSON. Les heures UTC sont exprimées à la seconde avec le suffixe `Z`. Activer la vérification du format `date-time` pour détecter les dates impossibles.

## Exemples et contrôle local

- [valid.json](valid.json) représente une station avec 8 vélos et 12 places.
- [invalid.json](invalid.json) omet volontairement `capacity`. Isoler ce message avant le calcul des ratios.
- [sample.jsonl](sample.jsonl) contient les 10 messages conformes du [jeu M4](../station.status.v1.test.jsonl). Le jeu M4 conserve ses 11 lignes, y compris le rejet attendu en ligne 7.

Depuis la racine du dépôt avec `pytest` et `jsonschema` installés, exécuter `python -m pytest -q tests/test_station_status.py`.

Le schéma vérifie la forme de l’identifiant. Le producteur assure son calcul. Deux messages identiques peuvent tous deux être valides. M4 déduplique par `event_id` et sépare les états par couple (`source`, `station_id`).
