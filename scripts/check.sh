#!/usr/bin/env bash
# Verifica el estado de la infraestructura: contenedores, HDFS, Spark y Kafka.
set -uo pipefail
cd "$(dirname "$0")/.."
TOPIC=$(grep -E '^KAFKA_TOPIC=' .env 2>/dev/null | cut -d= -f2); TOPIC=${TOPIC:-iot-sensores}

echo "== Contenedores"
docker compose ps --format 'table {{.Service}}\t{{.Status}}'

echo; echo "== HDFS: DataNodes vivos y replicación configurada"
docker compose exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|^Name:|DFS Remaining:" | head -8
echo "dfs.replication = $(docker compose exec -T namenode hdfs getconf -confKey dfs.replication 2>/dev/null)"

echo; echo "== Spark: Workers registrados en el Master"
docker compose exec -T spark-master python3 -c "
import json, urllib.request
d = json.load(urllib.request.urlopen('http://localhost:8080/json/'))
print(f\"Workers vivos: {d['aliveworkers']}  núcleos: {d['cores']}  memoria: {d['memory']} MB\")
for w in d['workers']:
    print(f\"  {w['host']}  {w['state']}  {w['cores']} núcleos  {w['memory']} MB\")
"

echo; echo "== Kafka: topic $TOPIC"
MSYS_NO_PATHCONV=1 docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC" 2>/dev/null
