#!/usr/bin/env bash
# Smoke test de l'environnement BikeFlow : un test par service, affiche OK / KO / SKIP.
#   SKIP = conteneur non démarré (profil non lancé).
# Usage : scripts/smoke_test.sh [kafka] [spark] [mongo] [airflow]   (défaut : tous)
# Code de sortie : 1 si au moins un KO, 0 sinon.
set -uo pipefail
cd "$(dirname "$0")/.."

if [[ -f .env ]]; then set -a; source .env; set +a; fi
AIRFLOW_PORT="${AIRFLOW_PORT:-8090}"
DC=(docker compose --profile all)
SERVICES=("${@:-kafka spark mongo airflow}")
SERVICES=(${SERVICES[*]})
LOG_DIR="$(mktemp -d)"
declare -A RESULT
FAILED=0

running() { [[ -n "$("${DC[@]}" ps --status running -q "$1" 2>/dev/null)" ]]; }

smoke_kafka() {
  local bin=/opt/kafka/bin bs=localhost:9092 topic=bikeflow.smoke-test
  "${DC[@]}" exec -T kafka $bin/kafka-topics.sh --bootstrap-server $bs \
      --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 &&
  "${DC[@]}" exec -T kafka $bin/kafka-topics.sh --bootstrap-server $bs --list | grep -qx "$topic" &&
  "${DC[@]}" exec -T kafka $bin/kafka-topics.sh --bootstrap-server $bs --delete --topic $topic
}

smoke_spark() {
  "${DC[@]}" exec -T spark python - <<'PY'
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

path = "/opt/bikeflow/data/tmp/smoke_delta"
spark = SparkSession.builder.appName("bikeflow-smoke").master("local[2]").getOrCreate()
spark.range(100).withColumnRenamed("id", "n").write.format("delta").mode("overwrite").save(path)
n = spark.read.format("delta").load(path).count()
op = DeltaTable.forPath(spark, path).history(1).collect()[0]["operation"]
print(f"spark={spark.version} rows={n} last_op={op}")
assert n == 100, n
spark.stop()
PY
}

smoke_mongo() {
  "${DC[@]}" exec -T mongo mongosh --quiet \
    -u "${MONGO_ROOT_USER:-bikeflow}" -p "${MONGO_ROOT_PASSWORD}" --authenticationDatabase admin \
    --eval '
      const c = db.getSiblingDB("bikeflow_smoke").smoke;
      c.insertOne({_id: "smoke", ts: new Date()});
      const ok = c.findOne({_id: "smoke"}) !== null;
      db.getSiblingDB("bikeflow_smoke").dropDatabase();
      if (!ok) { quit(1); } print("insert+find OK");'
}

smoke_airflow() {
  curl -fsS "http://localhost:${AIRFLOW_PORT}/api/v2/monitor/health" &&
  curl -fsS -o /dev/null "http://localhost:${AIRFLOW_PORT}/" || return 1
  echo
  # Le dag-processor relit le dossier toutes les 30 s : on attend jusqu'à 90 s.
  for _ in $(seq 1 18); do
    if "${DC[@]}" exec -T airflow airflow dags list -o plain 2>/dev/null | grep -q '^hello_bikeflow'; then
      echo "DAG hello_bikeflow chargé"; return 0
    fi
    sleep 5
  done
  "${DC[@]}" exec -T airflow airflow dags list-import-errors
  return 1
}

for svc in "${SERVICES[@]}"; do
  case "$svc" in kafka|spark|mongo|airflow) ;; *) echo "Service inconnu : $svc"; exit 2;; esac
  printf '%-8s ... ' "$svc"
  if ! running "$svc"; then
    RESULT[$svc]="SKIP (conteneur non démarré)"; echo "SKIP"; continue
  fi
  if "smoke_$svc" > "$LOG_DIR/$svc.log" 2>&1; then
    RESULT[$svc]="OK"; echo "OK"
  else
    RESULT[$svc]="KO (voir $LOG_DIR/$svc.log)"; FAILED=1; echo "KO"
    tail -n 20 "$LOG_DIR/$svc.log" | sed 's/^/    | /'
  fi
done

echo
echo "===== Smoke test BikeFlow ====="
for svc in "${SERVICES[@]}"; do printf '  %-8s %s\n' "$svc" "${RESULT[$svc]}"; done
[[ $FAILED -eq 0 ]] && rm -rf "$LOG_DIR"
exit $FAILED
