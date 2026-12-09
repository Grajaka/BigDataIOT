#!/usr/bin/env bash
# Prueba de persistencia [4.3]: toma una "foto" de HDFS y Kafka, elimina los contenedores
# (conservando los volúmenes), vuelve a levantar todo y compara la foto de antes y la de después.
# Requisito: haber corrido antes scripts/ingesta_hdfs.sh
# Uso:  scripts/prueba_persistencia.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
ARCHIVO=/datos/raw/historico.csv
TOPIC=${KAFKA_TOPIC:-iot-sensores}
EVID=docs/evidencias/$(date +%Y%m%d)_persistencia.log
TMP=$(mktemp -d)

hdfs() { docker compose exec -T namenode hdfs "$@"; }

foto() {
  echo "## Carpetas, archivos y bytes en /datos (hdfs dfs -count)"
  hdfs dfs -count /datos
  echo "## Checksum de $ARCHIVO"
  hdfs dfs -checksum "$ARCHIVO" | awk '{print $2, $3}'
  echo "## Bloques y estado (fsck)"
  hdfs fsck "$ARCHIVO" 2>/dev/null | grep -E "Total size:\s+[1-9]|Total blocks|Average block replication|Missing blocks|Corrupt blocks|is (HEALTHY|CORRUPT)"
  echo "## Último offset por partición del topic $TOPIC"
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$TOPIC"
}

{
  echo "# Prueba de persistencia - $(date '+%Y-%m-%d %H:%M:%S')"
  echo; echo "== 1. Foto ANTES del reinicio"
  foto | tee "$TMP/antes.txt"

  echo; echo "== 2. Eliminar contenedores (docker compose down, SIN -v: los volúmenes se conservan)"
  docker compose down 2>&1 | { grep -c "Container.*Removed" || true; } | sed "s/^/Contenedores eliminados: /"
  echo "Contenedores del proyecto que quedan: $(docker compose ps -aq | wc -l)"
  echo "Volúmenes que siguen existiendo:"
  docker volume ls --format '{{.Name}}' | grep -E "hdfs|kafka|spark"

  echo; echo "== 3. Levantar de nuevo (contenedores nuevos, mismos volúmenes)"
  NO_BUILD=1 scripts/start.sh > "$TMP/start.log" 2>&1 || { cat "$TMP/start.log"; exit 1; }
  echo "Esperando a que el NameNode salga de modo seguro..."
  hdfs dfsadmin -safemode wait

  echo; echo "== 4. Foto DESPUÉS del reinicio"
  foto | tee "$TMP/despues.txt"

  echo; echo "== 5. Comparación"
  if diff "$TMP/antes.txt" "$TMP/despues.txt"; then
    echo "RESULTADO: OK, los datos de HDFS y Kafka son idénticos antes y después del reinicio."
  else
    echo "RESULTADO: FALLÓ, hay diferencias (arriba)."
  fi
} 2>&1 | tee "$EVID"
rm -rf "$TMP"
