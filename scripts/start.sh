#!/usr/bin/env bash
# Construye (si hace falta) y levanta toda la infraestructura; espera a que los servicios estén sanos.
# Uso: scripts/start.sh            -> todos los servicios (2 Workers)
#      scripts/start.sh --workers 1 -> solo un Worker (escenario A de los experimentos)
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env

WORKERS=2
if [ "${1:-}" = "--workers" ]; then WORKERS="${2:-2}"; fi

# NO_BUILD=1 omite la construcción de imágenes (útil si ya están construidas y no hay internet)
BUILD_FLAG="--build"; [ -n "${NO_BUILD:-}" ] && BUILD_FLAG="--no-build"
docker compose up -d $BUILD_FLAG --wait namenode datanode1 datanode2 kafka spark-master
docker compose up -d --no-build kafka-init spark-history jupyter
if [ "$WORKERS" = "1" ]; then
  docker compose up -d --no-build spark-worker-1
  docker compose stop spark-worker-2 >/dev/null 2>&1 || true
else
  docker compose up -d --no-build spark-worker-1 spark-worker-2
fi
echo
echo "Servicios levantados. Interfaces:"
echo "  HDFS NameNode      http://localhost:9870"
echo "  Spark Master       http://localhost:8080"
echo "  Spark aplicación   http://localhost:4040 (mientras corre un job desde Jupyter)"
echo "  Spark History      http://localhost:18080"
echo "  JupyterLab         http://localhost:8888"
echo "Verificación: scripts/check.sh"
