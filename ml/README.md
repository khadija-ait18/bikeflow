# M3 — prévision H+1

## Première tranche J2

`forecast_baseline.py` lit un échantillon conforme à `gold.hourly`, fait un découpage
chronologique 70/30 et calcule deux prévisions séparées : départs et retours. La baseline est la
moyenne historique de la même station, du même jour de semaine et de la même heure locale.
Si ce créneau manque dans l’entraînement, elle applique les replis décrits dans le module. Le
rapport contient la MAE globale et par station.

`features.py` prépare le calendrier local, les lags Gold à 1 h / 24 h / 168 h et les moyennes
glissantes des 24 h / 168 h précédentes, décalées avant calcul. Les valeurs `departures` et
`arrivals` des lignes test servent seulement au calcul de la MAE ; elles ne sont pas copiées dans
les lignes de prévision. La météo observée n’est pas utilisée. Les lignes produites suivent la
proposition de contrat `contracts/gold.predictions/`.

```bash
python ml/forecast_baseline.py contracts/samples/gold_hourly_sample.parquet
```

Par défaut, le CSV de prévisions et le rapport MAE sont écrits dans `data/m3/`. Pour changer le
répertoire ou la part d’entraînement :

```bash
python ml/forecast_baseline.py contracts/samples/gold_hourly_sample.parquet \
  --out-dir data/m3 --train-fraction 0.70
```

Pour matérialiser les variables du même échantillon :

```bash
python ml/features.py contracts/samples/gold_hourly_sample.parquet \
  --output data/m3/features_sample.csv
```

## Suite prévue

1. Faire relire et publier le contrat `gold.predictions` dans `contracts/README.md`.
2. Comparer cette baseline à un Gradient Boosting sur les mêmes fenêtres chronologiques.
3. Fixer avec l’équipe le stock initial et les paramètres logistiques avant de définir le contrat
   `gold.routes` et l’évaluation du rééquilibrage.

