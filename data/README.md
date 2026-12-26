# `data/`

**Propriétaire :** Tous (structure : M2)

**Rôle :** Données locales (Delta, CSV, Parquet, checkpoints). **Ignoré par git** sauf ce README et `.gitkeep`. Monté dans les conteneurs sous `/opt/bikeflow/data`. Sous-dossier `tmp/` réservé aux essais (smoke test, `tests/test_delta_io.py`).
`raw/trips/AAAAMM/` : trajets bruts + `manifest.json` (`scripts/download_trips.py`) ;
`raw/gbfs/` : instantanés GBFS (`scripts/download_gbfs.py`) ;
`lakehouse/` : tables Delta `bronze/` et `silver/`, rapports qualité `_reports/` (`make bronze`, `make silver`) ;
`reference/` : résumé du profilage (notebook 02) et table détaillée des stations, avec les comptes de trajets (`make station-mapping`). La version partagée, sans compte, est dans [`reference/`](../reference/README.md), à la racine du dépôt.
