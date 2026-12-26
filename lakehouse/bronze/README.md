# `lakehouse/bronze/`

**Propriétaire :** M2

**Rôle :** Couche Bronze : données brutes gardées telles quelles, en texte, avec métadonnées d'ingestion.

| Fichier | Rôle |
|---|---|
| `ingest_trips.py` | CSV mensuels Citi Bike → `data/lakehouse/bronze/trips` (`make bronze MONTH=AAAAMM`) |

**Écriture :** un lot par mois de fichier, dans la partition `_ingest_month`. Relancer un mois
**remplace** sa partition (`replaceWhere`) sans toucher aux autres : la table n'est pas
« append-only ». Les versions précédentes restent dans l'historique Delta jusqu'au `VACUUM`.

Schéma, contrôles et mesures : [`docs/lakehouse.md`](../../docs/lakehouse.md).
