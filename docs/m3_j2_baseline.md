# M3 J2 — baseline H+1 et variables

**Propriétaire :** M3 (Latifa)  
**Entrée :** échantillon `gold.hourly` du dépôt M2, 5 stations × 14 jours  
**Cible :** départs et retours par station pendant `[t, t + 1 h[`  
**Modèle :** moyenne historique par station, jour et heure locale, décalage UTC inclus

## Protocole

- L’échantillon est ordonné par `hour_start` UTC et partagé chronologiquement : 70 % pour les
  moyennes de référence et 30 % pour l’évaluation.
- La référence utilise les lignes d’entraînement de la même station et du même créneau hebdomadaire,
  avec le décalage UTC pour distinguer les deux heures locales répétées au changement d’heure.
- Repli si un créneau manque : moyenne station × heure locale, moyenne station, moyenne réseau ×
  créneau, moyenne réseau × heure locale, puis moyenne réseau.
- Les départs et les retours sont prévus et évalués séparément avec la MAE.
- La météo observée est exclue. Elle ne pourra être utilisée qu’à partir d’une prévision météo
  disponible à l’heure de décision.
- Les prévisions émises et les mesures réelles restent dans des fichiers distincts.

## Résultat obtenu sur l’échantillon

| Mesure | Valeur |
|---|---:|
| Lignes d’entraînement | 1 175 |
| Lignes de test | 505 |
| Première heure de test | 2026-11-18 19:00 UTC |
| Fin de la période de test (exclue) | 2026-11-23 00:00 UTC |
| MAE départs | 5,408 trajets / station / heure |
| MAE retours | 5,420 trajets / station / heure |

| Station | Lignes test | MAE départs | MAE retours |
|---|---:|---:|---:|
| `5250.05` | 101 | 2,832 | 2,950 |
| `5905.14` | 101 | 7,941 | 7,475 |
| `6140.05` | 101 | 10,277 | 10,743 |
| `6561.01` | 101 | 1,277 | 1,218 |
| `6955.05` | 101 | 4,713 | 4,713 |

Les valeurs sont reproduites dans `data/m3/baseline_metrics.json`; les prévisions sont dans
`data/m3/gold_predictions_baseline.csv`.

## Variables préparées pour J3

`ml/features.py` fournit les variables calendaires locales (jour, heure, week-end, décalage UTC),
les lags Gold à 1 h, 24 h et 168 h, et des moyennes glissantes de départs/retours sur les 24 h et
168 h précédentes. Les fenêtres glissantes sont décalées d’une ligne avant calcul : l’observation
cible n’entre pas dans ses propres variables.

## Limites et suite

Ce résultat est une première mesure sur cinq stations et quatorze jours sélectionnés ; il ne prouve
pas une performance sur l’ensemble du réseau ni sur les autres saisons. Tous les créneaux test ont
trouvé l’historique hebdomadaire de leur station, donc aucun repli n’a été nécessaire.

J3 : comparer cette référence au Gradient Boosting sur un découpage chronologique commun, sur le
Gold complet fourni par M2, puis rapporter les MAE globales et par station. La météo reste hors
variables tant qu’une prévision disponible au moment `t` n’est pas fournie avec son horodatage.

Commande utilisée :

```bash
python ml/forecast_baseline.py contracts/samples/gold_hourly_sample.csv --out-dir data/m3
```

