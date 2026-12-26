# Contrat `gold.hourly.export` — export Parquet de Gold pour le dashboard

**Statut : validé par M4 (26/12/2026).** Contrat documentaire : l'export sera implémenté au J5.

| | |
|---|---|
| **Propriétaire (producteur)** | M2, étape export du DAG Airflow |
| **Consommateur** | M4 (dashboard Streamlit), sans Spark |
| **Source** | table Delta [`gold.hourly`](../gold.hourly/README.md) |
| **Emplacement** | `data/exports/gold_hourly/` (ignoré par git) |
| **Format** | dossier Parquet partitionné par `hour_date`, jamais un fichier unique |
| **Fréquence** | après chaque mise à jour réussie de `gold.hourly` |
| **Clé unique** | (`station_id`, `hour_start`), comme `gold.hourly` |
| **Schéma** | [`../gold.hourly/schema.json`](../gold.hourly/schema.json), sans copie ici |

## Organisation des fichiers

```
data/exports/gold_hourly/
├── manifest.json                      # désigne l'export courant ; à lire en premier
└── export_20270105T020000Z/           # un export complet, jamais modifié ensuite
    ├── hour_date=2026-11-01/part-….parquet
    ├── hour_date=2026-11-02/part-….parquet
    └── …
```

Ne pas lire `data/exports/gold_hourly/` directement : la lecture échoue sur `manifest.json` et
mélangerait deux exports. Toujours passer par le `data_dir` du manifeste.

## Colonnes

Exactement les 14 colonnes de `gold.hourly`, mêmes noms, même ordre, mêmes types.

| Colonnes | Type Delta | Type Arrow à la lecture |
|---|---|---|
| `station_id`, `hour_local` | string | `string` |
| `hour_start` | timestamp (UTC) | `timestamp[us, tz=UTC]` |
| `departures`, `arrivals` | long | `int64` |
| `temperature`, `precipitation` | double | `double` |
| `departures_lag_1h`, `departures_lag_24h`, `departures_lag_168h` | long | `int64` |
| `arrivals_lag_1h`, `arrivals_lag_24h`, `arrivals_lag_168h` | long | `int64` |
| `hour_date` | date | `date32` si le type est déclaré à la lecture (voir ci-dessous) |

- Le JSON Schema décrit la forme JSON : `hour_start` y est un texte en `Z`. Dans le Parquet, c'est
  un vrai timestamp.
- `hour_date` est stockée dans le nom des dossiers, pas dans les fichiers. Sans type déclaré,
  pandas la lit comme une catégorie de textes.
- Les lags peuvent être nuls. Par défaut, pandas convertit alors ces entiers en `float64` ;
  `dtype_backend="numpy_nullable"` les garde en `Int64`.

## `hour_start` en UTC

**Règle pour M2 :** écrire avec `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS`. Par
défaut, Spark écrit en `INT96`, un format sans fuseau :

| Écriture Spark | pyarrow | pandas |
|---|---|---|
| `INT96` (défaut, **interdit ici**) | `timestamp[ns]` | `datetime64[ns]`, sans fuseau |
| `TIMESTAMP_MICROS` (**exigé**) | `timestamp[us, tz=UTC]` | `datetime64[us, UTC]` |

Constaté avec les versions de l'image commune (pandas 2.2.3, pyarrow 17.0.0).

**Règle pour M4 :** `hour_start` arrive déjà en UTC, ne pas appeler `tz_localize`. Pour afficher
l'heure de New York : `df["hour_start"].dt.tz_convert("America/New_York")`. Si
`df["hour_start"].dt.tz` vaut `None`, l'export ne respecte pas ce contrat : le signaler à M2.

## `manifest.json`

```json
{
  "data_dir": "export_20270105T020000Z",
  "generated_at": "2027-01-05T02:00:00Z",
  "row_count": 1761403,
  "months": ["202611"],
  "hour_start_min": "2026-11-01T04:00:00Z",
  "hour_start_max": "2026-12-01T04:00:00Z"
}
```

| Champ | Sens |
|---|---|
| `data_dir` | Dossier de l'export courant, relatif à `data/exports/gold_hourly/` |
| `generated_at` | Date de génération, UTC |
| `row_count` | Nombre total de lignes de l'export, égal à celui de `gold.hourly` |
| `months` | Mois couverts, `AAAAMM`, triés. Ce sont des mois **de New York**, comme dans `make silver` |
| `hour_start_min`, `hour_start_max` | Première et dernière heures présentes, UTC, incluses |

Les valeurs ci-dessus sont illustratives. Un mois de New York déborde en UTC : `202611` contient
aussi la partition `hour_date=2026-12-01`.

## Rafraîchissement atomique

Un dossier non vide ne peut pas être remplacé par un seul renommage. Chaque export a donc son
propre dossier, et c'est le remplacement du manifeste, un fichier, qui fait la bascule.

**M2, dans l'ordre :**

1. Écrire tout l'export dans `data/exports/gold_hourly/_tmp_<AAAAMMJJThhmmssZ>/`.
2. Le relire et contrôler : 14 colonnes, types, nombre de lignes égal à Gold, clé unique.
3. Renommer le dossier en `export_<AAAAMMJJThhmmssZ>/`.
4. Écrire `manifest.json.tmp`, puis le renommer en `manifest.json` (`os.replace`).
5. Supprimer les anciens exports, sauf le précédent : un dashboard peut être en train de le lire.

Si une étape échoue avant la 4, l'ancien manifeste reste en place et le dashboard garde le
dernier export valide.

**M4 :** lire le manifeste, puis uniquement `data_dir`. Sans manifeste, afficher « données
historiques indisponibles ». Si `data_dir` a disparu pendant la lecture, relire le manifeste et
réessayer une fois. Garder `generated_at` comme clé de cache.

## Lecture de référence

```python
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds

EXPORT = Path("data/exports/gold_hourly")
PARTITION = ds.partitioning(pa.schema([("hour_date", pa.date32())]), flavor="hive")


def load_gold_hourly(filters=None):
    """filters : par exemple [("hour_date", ">=", datetime.date(2026, 11, 20))]."""
    manifest = json.loads((EXPORT / "manifest.json").read_text())
    df = pd.read_parquet(EXPORT / manifest["data_dir"], partitioning=PARTITION, filters=filters,
                         dtype_backend="numpy_nullable")
    if filters is None and len(df) != manifest["row_count"]:
        raise ValueError(f"export incomplet : {len(df)} lignes, {manifest['row_count']} attendues")
    return manifest, df
```

Un mois compte environ 1,8 million de lignes : filtrer sur `hour_date` dès que possible.

Pour relier l'export à MongoDB, appliquer la
[règle de correspondance des stations](../README.md#règle-de-jointure-des-stations).
