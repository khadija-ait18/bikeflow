# BikeFlow — Contrat MongoDB `alerts` v1

Propriétaire : M4 (streaming). Consommateur : M4 (dashboard). Proposition à valider en équipe.

## Sémantique

Un document représente un épisode d'alerte, non une observation. Une famille BIKES couvre LOW_BIKES/EMPTY ; DOCKS couvre LOW_DOCKS/FULL. Les deux familles sont indépendantes. Une station installée et un service autorisé sont requis. Seuil préventif initial configurable : 20 %. Le zéro est critique ; un taux strictement positif inférieur ou égal au seuil est préventif. Les alertes critiques sont affichées en premier.

- Ouverture : créer un épisode ACTIVE ; `opened_at` et `last_seen_at` correspondent à `event_time`.
- Persistance ou changement de gravité : conserver `alert_id`, `opened_at`, `opening_event_id` ; actualiser le type, la gravité, les compteurs, `last_seen_at` et `last_event_id`.
- Résolution : passer à RESOLVED lorsque le service revient à la normale, ferme ou que la station n'est plus installée. Renseigner `resolved_at`, `resolution_event_id` et `resolution_reason`. Les compteurs, type, gravité et `last_seen_at` restent ceux de la dernière observation confirmant l'alerte. Une nouvelle rupture ouvre un nouvel épisode.
- Absence de données : ne pas résoudre automatiquement ; afficher la fraîcheur séparément à partir de station_state.
- Doublons et observations anciennes : aucun changement d'état ni d'épisode. L'ordre des événements de même date reste à convenir avec M1.

## Identité et index

`alert_id` = SHA-256 hexadécimal de la sérialisation JSON UTF-8 compacte du tableau `[source, station_id, alert_family, opening_event_id]` (Python : `json.dumps(values, ensure_ascii=False, separators=(',', ':'))`). Identifiant stable lors des réessais. Index unique sur `alert_id` ; index composé unique partiel sur `(source, station_id, alert_family)` avec `partialFilterExpression={"status":"ACTIVE"}`. Index de consultation sur `(source, status, severity, last_seen_at)`. Les écritures doivent être idempotentes, protégées contre les événements anciens ; tester notamment une interruption entre les écritures station_state et alerts, sans supposer une transaction multi-document sur le MongoDB standalone actuel.

## Dates et validation

Les dates JSON sont ISO 8601 UTC suffixées Z ; convertir en Date BSON dans MongoDB. Les champs de résolution sont nuls pour ACTIVE. `schema_version` versionne ce document de sortie. `_id` est un détail de stockage exclu des exemples. Le JSON Schema vérifie types, champs, familles, gravités et statut ; l'ordre chronologique (`opened_at <= last_seen_at <= resolved_at` si résolu), le calcul de l'identifiant, les règles métier et l'unicité nécessitent des tests complémentaires. `sample.jsonl` présente trois versions successives du même épisode fictif, à appliquer dans l'ordre (pas trois insertions indépendantes). `invalid.json` illustre une gravité incompatible avec EMPTY. Conservation des historiques et réinitialisation du rejeu à convenir avec M2/M1.
