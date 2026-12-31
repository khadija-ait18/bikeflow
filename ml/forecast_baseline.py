"""Baseline M3 H+1 : moyenne historique station × créneau hebdomadaire.

Entrée : un fichier Parquet ou CSV conforme au contrat `gold.hourly`.
Sortie : un CSV de prévisions conforme au contrat `gold.predictions` et un rapport MAE.

Le découpage est chronologique. Les moyennes sont ajustées sur le premier segment uniquement.
Le repli, dans l'ordre, est : même station/créneau hebdomadaire, station/même heure locale,
moyenne de station, même créneau hebdomadaire réseau, même heure locale réseau, moyenne réseau.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

if __package__:
    from .features import build_features
else:  # Permet aussi `python ml/forecast_baseline.py ...` depuis la racine du dépôt.
    from features import build_features

REQUIRED = {
    "station_id", "hour_start", "hour_local", "departures", "arrivals",
}
TARGETS = ("departures", "arrivals")
MODEL_NAME = "weekly_slot_mean"
MODEL_VERSION = "v1"


def _mean_maps(train: pd.DataFrame, target: str) -> dict[str, dict]:
    values = train[target].astype(float)
    work = train[["station_id", "weekday", "local_hour", "utc_offset_minutes"]].copy()
    work[target] = values
    return {
        "station_weekly": work.groupby(["station_id", "weekday", "local_hour", "utc_offset_minutes"])[target].mean().to_dict(),
        "station_hour": work.groupby(["station_id", "local_hour", "utc_offset_minutes"])[target].mean().to_dict(),
        "station": work.groupby("station_id")[target].mean().to_dict(),
        "network_weekly": work.groupby(["weekday", "local_hour", "utc_offset_minutes"])[target].mean().to_dict(),
        "network_hour": work.groupby(["local_hour", "utc_offset_minutes"])[target].mean().to_dict(),
        "network": float(values.mean()),
    }


def _predict(row, maps: dict) -> tuple[float, str]:
    candidates = (
        ("station_weekly", (row.station_id, row.weekday, row.local_hour, row.utc_offset_minutes)),
        ("station_hour", (row.station_id, row.local_hour, row.utc_offset_minutes)),
        ("station", row.station_id),
        ("network_weekly", (row.weekday, row.local_hour, row.utc_offset_minutes)),
        ("network_hour", (row.local_hour, row.utc_offset_minutes)),
    )
    for name, key in candidates:
        if key in maps[name]:
            return max(0.0, float(maps[name][key])), name
    return max(0.0, float(maps["network"])), "network"


def evaluate(data: pd.DataFrame, train_fraction: float = 0.70) -> tuple[pd.DataFrame, dict]:
    """Produit les prévisions du segment test et les MAE départs/retours séparées."""
    missing = REQUIRED - set(data.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes dans gold.hourly : {sorted(missing)}")
    if not 0.5 <= train_fraction < 1.0:
        raise ValueError("train_fraction doit être dans [0.5, 1.0[")

    frame = build_features(data)
    if frame[list(TARGETS)].isna().any().any():
        raise ValueError("departures et arrivals doivent être renseignés pour l’évaluation")
    if (frame[list(TARGETS)] < 0).any().any():
        raise ValueError("departures et arrivals doivent être non négatifs")

    frame["weekday"] = frame["weekday_local"]
    frame["local_hour"] = frame["hour_local_num"]
    hours = sorted(frame["hour_start"].unique())
    if len(hours) < 2:
        raise ValueError("Il faut au moins deux heures distinctes pour un découpage chronologique")
    split = min(len(hours) - 1, max(1, int(len(hours) * train_fraction)))
    cutoff = pd.Timestamp(hours[split - 1])
    train = frame[frame["hour_start"] <= cutoff]
    test = frame[frame["hour_start"] > cutoff].sort_values(["hour_start", "station_id"])

    maps = {target: _mean_maps(train, target) for target in TARGETS}
    generated_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    cutoff_text = cutoff.isoformat().replace("+00:00", "Z")
    run_id = "baseline-" + cutoff.strftime("%Y%m%dT%H%M%SZ")
    records, errors, fallback_counts = [], {target: [] for target in TARGETS}, {target: {} for target in TARGETS}

    for row in test.itertuples(index=False):
        record = {
            "station_id": row.station_id,
            "target_hour_start": row.hour_start.isoformat().replace("+00:00", "Z"),
            "target_date": row.hour_start.strftime("%Y-%m-%d"),
            "model_name": MODEL_NAME,
            "model_version": MODEL_VERSION,
            "run_id": run_id,
            "generated_at": generated_at,
            "training_cutoff": cutoff_text,
            "schema_version": 1,
        }
        for target, output in (("departures", "predicted_departures"), ("arrivals", "predicted_arrivals")):
            prediction, fallback = _predict(row, maps[target])
            record[output] = prediction
            errors[target].append(abs(float(getattr(row, target)) - prediction))
            fallback_counts[target][fallback] = fallback_counts[target].get(fallback, 0) + 1
        records.append(record)

    predictions = pd.DataFrame.from_records(records)
    metrics = {
        "model_name": MODEL_NAME,
        "model_version": MODEL_VERSION,
        "train_fraction": train_fraction,
        "training_cutoff": cutoff_text,
        "test_start": test["hour_start"].min().isoformat().replace("+00:00", "Z"),
        "test_end_exclusive": (test["hour_start"].max() + pd.Timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
        "rows_train": int(len(train)),
        "rows_test": int(len(test)),
        "mae_departures": float(sum(errors["departures"]) / len(errors["departures"])),
        "mae_arrivals": float(sum(errors["arrivals"]) / len(errors["arrivals"])),
        "mae_by_station": {
            str(station): {
                "rows": int(len(group)),
                "mae_departures": float((group["departures"] - group["predicted_departures"]).abs().mean()),
                "mae_arrivals": float((group["arrivals"] - group["predicted_arrivals"]).abs().mean()),
            }
            for station, group in (
                test[["station_id", "departures", "arrivals"]]
                .assign(predicted_departures=predictions["predicted_departures"].to_numpy(),
                        predicted_arrivals=predictions["predicted_arrivals"].to_numpy())
                .groupby("station_id", sort=True)
            )
        },
        "fallback_counts": fallback_counts,
        "weather_used": False,
    }
    return predictions, metrics


def load(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".parquet":
        return pd.read_parquet(path)
    if path.suffix.lower() == ".csv":
        return pd.read_csv(path)
    raise ValueError("Le fichier d’entrée doit être .parquet ou .csv")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="fichier conforme à gold.hourly (Parquet ou CSV)")
    parser.add_argument("--out-dir", type=Path, default=Path("data/m3"))
    parser.add_argument("--train-fraction", type=float, default=0.70)
    args = parser.parse_args(argv)
    predictions, metrics = evaluate(load(args.input), args.train_fraction)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    predictions.to_csv(args.out_dir / "gold_predictions_baseline.csv", index=False)
    (args.out_dir / "baseline_metrics.json").write_text(
        json.dumps(metrics, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(json.dumps(metrics, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
