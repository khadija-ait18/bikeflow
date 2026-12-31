# Contrat `gold.predictions` — prévisions M3 à H+1

| | |
|---|---|
| **Propriétaire (producteur)** | M3 |
| **Consommateurs** | M3 (rééquilibrage), M4 (dashboard) |
| **Source** | `gold.hourly` et uniquement les informations disponibles à l’heure de décision |
| **Emplacement proposé** | `data/lakehouse/gold/predictions` (Delta) |
| **Grain** | une ligne par station, heure cible, modèle et exécution |
| **Clé fonctionnelle** | (`station_id`, `target_hour_start`, `model_name`, `model_version`, `run_id`) |
| **Partitionnement proposé** | `target_date`, date UTC de `target_hour_start` |
| **Schéma** | [`schema.json`](schema.json) |

## Sens des champs

| Champ | Type Delta proposé | Sens |
|---|---|---|
| `station_id` | string | Identifiant de station du contrat `gold.hourly`. |
| `target_hour_start` | timestamp UTC | Heure de décision `t` et début de la cible `[t, t + 1 h[`. À 10 h, la prévision couvre 10 h inclus à 11 h exclu. |
| `target_date` | date | Date UTC de `target_hour_start`, utilisée pour le partitionnement. |
| `predicted_departures` | double | Nombre prédit de départs pendant l’heure cible ; non négatif, potentiellement décimal avant arrondi opérationnel. |
| `predicted_arrivals` | double | Nombre prédit de retours pendant l’heure cible ; non négatif, potentiellement décimal avant arrondi opérationnel. |
| `model_name` | string | Identifiant lisible du modèle, par exemple `weekly_slot_mean` ou `gradient_boosting`. |
| `model_version` | string | Version de la configuration ou du modèle entraîné. |
| `run_id` | string | Identifiant d’une exécution d’entraînement/inférence ou d’une fenêtre de backtest. |
| `generated_at` | timestamp UTC | Instant de production de cette ligne. |
| `training_cutoff` | timestamp UTC | Dernière heure de données d’apprentissage autorisée pour cette prévision. Elle doit être strictement antérieure à `target_hour_start`. |
| `schema_version` | integer | Version du contrat, initialement `1`. |

Les prévisions de départs et de retours restent deux cibles distinctes. Le contrat ne contient pas
les valeurs observées : elles servent à l’évaluation, pas à la table de prévisions consommée par
les tournées ou le dashboard. Les sorties continues ne sont arrondies qu’au moment de la simulation
opérationnelle, selon une règle documentée par M3.

## Règles d’utilisation et de prévention des fuites

- Les horodatages sont en UTC et suffixés par `Z` dans les échanges JSON.
- Une ligne prédit les départs et retours d’une station pendant `[target_hour_start,
  target_hour_start + 1 h[`, conformément à la définition H+1.
- Les caractéristiques doivent être disponibles à l’heure de décision. Les décalages de `gold.hourly`
  ne contiennent que le passé. La météo observée pendant l’heure cible ne peut pas remplacer une
  prévision météo réellement disponible à l’heure de décision.
- `training_cutoff < target_hour_start` est une règle métier à contrôler dans le code producteur ;
  JSON Schema ne compare pas les valeurs de deux champs date.
- Plusieurs modèles et exécutions peuvent produire une prévision pour la même station et la même
  heure. `model_name`, `model_version` et `run_id` les distinguent.
- Cette proposition doit être revue par M2 et M4 avant publication dans `contracts/README.md`.

## Fichiers d’exemple

- `valid.json` : exemple accepté par le schéma.
- `invalid.json` : exemple rejeté car une prévision de départs est négative.
- `sample.jsonl` : deux modèles fictifs prédisent la même station et la même heure cible.

