# Démarrer Kafka avec une adresse IPv4 identique côté Docker et côté Python.
$port = 9092
if (Test-Path "$PSScriptRoot/../.env") {
    $line = Get-Content "$PSScriptRoot/../.env" | Select-String '^KAFKA_PORT=(\d+)$'
    if ($line) { $port = [int]$line.Matches[0].Groups[1].Value }
}
if ($port -ne 9092) { throw "Le test M1 attend KAFKA_PORT=9092." }
$override = @"
services:
  kafka:
    ports: !override
      - '127.0.0.1:9092:9092'
    environment:
      KAFKA_ADVERTISED_LISTENERS: 'INTERNAL://kafka:29092,EXTERNAL://127.0.0.1:9092'
"@
$override | docker compose -f "$PSScriptRoot/../docker-compose.yml" -f - --profile streaming up -d --wait --wait-timeout 120 kafka
if ($LASTEXITCODE -ne 0) { throw "Kafka indisponible" }
