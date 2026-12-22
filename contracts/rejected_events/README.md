# BikeFlow — Contrat MongoDB `rejected_events` v1

Propriétaire : M4. Consommateur : M4 (diagnostic qualité). Proposition à valider avec M1/M2.

Un document représente un message Kafka rejeté pour erreur de données, et non un incident de disponibilité. Les doublons et observations tardives valides sont comptabilisés séparément. Une panne MongoDB ou Spark doit déclencher une reprise, pas un rejet métier.

## Champs et identité

- `rejection_id` : SHA-256 hexadécimal du tableau JSON compact UTF-8 `[topic, partition, offset]` (Python : `json.dumps(values, ensure_ascii=False, separators=(',', ':'))`). Index unique sur cet identifiant ; upsert avec `$setOnInsert` pour conserver le premier rejet.
- `event_id` : identifiant reçu si exploitable, sinon null ; ne pas inventer d'identifiant producteur.
- `raw_payload` : aperçu textuel du message, éventuellement expurgé, limité à 16 384 caractères ; null si le contenu ne peut être décodé ou conservé sans risque. `payload_truncated` indique une troncature. Ne pas enregistrer de secrets ou données personnelles ; ne jamais publier les rejets réels dans Git.
- `errors` : liste non vide de motifs structurés (`code`, `field` nullable, `message`). Les erreurs ne doivent pas reproduire de secrets.
- `rejected_at` : instant du premier rejet, UTC ; Date BSON dans MongoDB.
- `topic`, `partition`, `offset` : coordonnées Kafka ; partition et offset non négatifs.
- `schema_version` : version du contrat de sortie (1). `_id` MongoDB absent des exemples.

L'identité suppose un seul cluster et une génération de topic stable. En cas de recréation du topic ou de changement de cluster, isoler les données ou introduire un identifiant de génération avant de réutiliser les offsets. Index de consultation sur `rejected_at` ; durée de conservation à convenir avec M2, sans TTL automatique avant validation.

## Validation

JSON Schema Draft 2020-12, dates ISO 8601 UTC suffixées Z, contrôle de format activé. Le schéma ne vérifie pas le calcul du hash ni la correspondance exacte entre erreurs et contenu : tests métier nécessaires. Les exemples sont fictifs et illustratifs, non des événements complets du contrat M1. `invalid.json` possède un offset négatif et un commentaire explicatif. Les rejets locaux sans Kafka restent en mémoire dans le prototype et ne relèvent pas de ce contrat.
