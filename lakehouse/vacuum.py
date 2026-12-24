"""VACUUM des tables Delta Bronze, Silver et quarantaine. Propriétaire : M2.

    make vacuum                       rétention de 168 h (7 jours)
    make vacuum RETAIN_HOURS=720
    make vacuum RETAIN_HOURS=24 FORCE=1

Supprime les fichiers qui ne sont plus dans la version active depuis plus de `retain_hours`.
Les données actuelles ne changent pas, mais les versions antérieures deviennent illisibles.
Sous 168 h, Delta refuse par sécurité ; `--force` lève ce contrôle. Ne le faire que si aucun
autre job ne lit ni n'écrit ces tables. Politique : docs/lakehouse.md, section 6.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from delta.tables import DeltaTable

from lakehouse.jobs import DATA_DIR, bronze_trips, silver_rejected, silver_trips, spark_session

DEFAULT_RETAIN_HOURS = 168
SAFETY_CHECK = "spark.databricks.delta.retentionDurationCheck.enabled"


def retain_arg(value: str) -> int:
    if not value.isdecimal():
        raise argparse.ArgumentTypeError(f"nombre d'heures entier et positif attendu, reçu : {value!r}")
    return int(value)


def _disk_bytes(path: str) -> int:
    return sum(f.stat().st_size for f in Path(path).rglob("*.parquet") if "_delta_log" not in f.parts)


def vacuum(spark, retain_hours: int = DEFAULT_RETAIN_HOURS, force: bool = False,
           data_dir: Path = DATA_DIR) -> list[dict]:
    """Purge les tables existantes ; renvoie la taille des données avant et après, par table."""
    if retain_hours < DEFAULT_RETAIN_HOURS and not force:
        raise SystemExit(f"rétention de {retain_hours} h inférieure à {DEFAULT_RETAIN_HOURS} h : un job en "
                         "cours pourrait perdre ses fichiers. Pour confirmer : FORCE=1 (--force)")
    previous = spark.conf.get(SAFETY_CHECK, "true")
    if force:
        spark.conf.set(SAFETY_CHECK, "false")
    try:
        out = []
        for path in (bronze_trips(data_dir), silver_trips(data_dir), silver_rejected(data_dir)):
            if not DeltaTable.isDeltaTable(spark, path):
                out.append({"table": path, "statut": "absente"})
                continue
            before = _disk_bytes(path)
            DeltaTable.forPath(spark, path).vacuum(retain_hours)
            after = _disk_bytes(path)
            out.append({"table": path, "statut": "ok", "octets_avant": before,
                        "octets_apres": after, "octets_liberes": before - after})
        return out
    finally:
        spark.conf.set(SAFETY_CHECK, previous)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--retain-hours", type=retain_arg, default=DEFAULT_RETAIN_HOURS)
    p.add_argument("--force", action="store_true", help="autoriser une rétention inférieure à 168 h")
    args = p.parse_args(argv)
    spark = spark_session("vacuum")
    try:
        result = vacuum(spark, args.retain_hours, args.force)
        print(json.dumps({"retention_h": args.retain_hours, "tables": result}, indent=2, ensure_ascii=False))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
