# station_state — contrat MongoDB v1 (proposition M4)

Producteur : M4 (Spark Structured Streaming). Consommateur : M4 (Streamlit). Base : `bikeflow`.

Un document par couple (`source`, `station_id`) ; index composé unique. Mise à jour uniquement si `event_time` est plus récent ; ordre des observations simultanées à confirmer avec M1. Les doublons ne modifient pas l'état. Le rejeu reste séparé du direct ; plusieurs sessions de rejeu simultanées ne sont pas couvertes par v1.

Les 14 champs d'entrée sont conservés. `schema_version=1` désigne ici la version du contrat d'entrée conservée ; la version de cette interface est documentée séparément dans ce README. `processed_at` est l'heure UTC du traitement. Les trois dates sont des chaînes ISO 8601 UTC avec Z dans les exemples JSON, converties en dates BSON dans MongoDB. Le champ technique `_id` de MongoDB est exclu de la projection JSON validée par ce schéma.

`bikes_ratio=bikes_available/capacity` et `docks_ratio=docks_available/capacity` (fractions, pas pourcentages). Les ratios ne sont pas plafonnés artificiellement : un compteur supérieur à la capacité doit être signalé pour contrôle métier ; la politique de rejet correspondante reste à convenir avec M1. Ne pas déduire les places des vélos.

Statut : NOT_INSTALLED si non installée ; sinon OPEN si les deux services sont autorisés, RENTING_ONLY si location seule, RETURNING_ONLY si retour seul, CLOSED sinon. Les alertes EMPTY et FULL exigent une station installée et le service correspondant autorisé. LOW_BIKES et LOW_DOCKS exigent en plus une disponibilité strictement positive et un ratio inférieur ou égal au seuil configurable (0,20 initialement). CRITICAL si au moins une alerte critique ; WARNING si préventive seule ; NORMAL sinon. La fraîcheur est calculée à la consultation (horloge réelle pour live, simulée pour replay).

Le JSON Schema vérifie la structure, les types, les bornes simples et les valeurs autorisées ; les relations entre champs, la cohérence des ratios et alertes, et l'ordre temporel nécessitent des tests métier supplémentaires. `invalid.json` est rejeté car sa capacité vaut zéro. Toutes les données sont fictives ; les event_id illustratifs ne préjugent pas de la construction définitive M1.
