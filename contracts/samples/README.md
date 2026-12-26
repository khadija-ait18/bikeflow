# `contracts/samples/` — échantillons pour démarrer sans le lakehouse

**Propriétaire :** M2. **Consommateur :** M3.

| Fichier | Contenu |
|---|---|
| `gold_hourly_sample.parquet` | 1 680 lignes au schéma [`gold.hourly`](../gold.hourly/README.md) : 5 stations × 14 jours × 24 h |
| `gold_hourly_sample.csv` | mêmes lignes ; `hour_start` en texte ISO 8601 `Z`, lags vides = null |

- **Données** : comptes **calculés sur de vrais trajets** Citi Bike de novembre 2026 (pas
  inventés), du `2026-11-09T00:00Z` au `2026-11-23T00:00Z` (exclu). Les lags viennent du mois
  entier, donc aucun n'est nul dans la fenêtre. Météo vide (`temperature`, `precipitation` nulles).
- **Stations** (rangs 1, 10, 100, 500, 1000 par départs du mois, stations NYC appariées à GBFS) :

  | station_id | Nom | Départs (14 j) | Moyenne / h |
  |---|---|---|---|
  | `6140.05` | W 21 St & 6 Ave | 6 879 | 20,5 |
  | `5905.14` | University Pl & E 14 St | 4 739 | 14,1 |
  | `6955.05` | W 54 St & 11 Ave | 3 026 | 9,0 |
  | `5250.05` | Bushwick Ave & Powers St | 1 317 | 3,9 |
  | `6561.01` | 81 St & 34 Ave | 441 | 1,3 |

- La fenêtre ne contient pas Thanksgiving (26 nov.) ; elle contient deux week-ends et deux
  jours anormalement creux (12 et 13 nov. : 80 600 et 72 394 trajets sur tout le réseau, contre
  une médiane de 134 000 ; cause non vérifiée, la météo le dira).
- **Régénérer** : `docker compose exec spark python scripts/make_gold_hourly_sample.py`
  (nécessite les CSV du mois et `data/reference/station_mapping_202611.csv`, produit par `make station-mapping MONTH=202611`).
- Agrégats horaires par station : aucune donnée personnelle (loi 09-08).

## Source et licence

Données Citi Bike (Lyft Bikes and Scooters, LLC), utilisées selon le
[Citi Bike Data License Agreement](https://citibikenyc.com/data-sharing-policy).

Ces fichiers sont des agrégats dérivés, fournis comme matériau de test d'un projet académique
non commercial (clause 2(b) de la licence). Ne pas les extraire ni les republier comme jeu de
données autonome. BikeFlow n'est ni affilié à Lyft, Citigroup ou Citi Bike, ni approuvé par eux
(clause 2(g)).
