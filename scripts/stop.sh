#!/usr/bin/env bash
# Detiene la infraestructura conservando los datos en los volúmenes.
# Uso: scripts/stop.sh          -> detiene los contenedores (los datos se conservan)
#      scripts/stop.sh --purge  -> elimina contenedores Y volúmenes (borra HDFS, Kafka y eventos de Spark)
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" = "--purge" ]; then
  read -r -p "Esto borra todos los datos de HDFS y Kafka. Escriba SI para continuar: " ok
  [ "$ok" = "SI" ] && docker compose down -v
else
  docker compose stop
fi
