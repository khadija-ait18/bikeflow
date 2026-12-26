# `lakehouse/silver/`

**Propriétaire :** M2

**Rôle :** Couche Silver : données nettoyées, typées, dédupliquées et validées.

| Fichier | Rôle |
|---|---|
| `trips_transform.py` | Typage, conversion UTC et règles de qualité (fonctions pures) |
| `build_trips.py` | Bronze → `silver/trips`, `silver/trips_rejected` et rapport JSON (`make silver MONTH=AAAAMM`) |

Contrat : [`silver.trips`](../../contracts/silver.trips/README.md).
Fonctionnement et mesures : [`docs/lakehouse.md`](../../docs/lakehouse.md).
