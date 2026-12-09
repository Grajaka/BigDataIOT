#!/usr/bin/env bash
# Prueba de carga del streaming [4.6]: el job de streaming corre mientras el productor sube la
# frecuencia por niveles (60 s cada uno). El progreso de cada microbatch queda en el log del job.
# Escribe en /exp (no toca los resultados reales) y lo borra al final.
# Uso:  bash experiments/carga_streaming.sh            (niveles 50, 200, 500 y 1000 ev/s)
#       NIVELES="20 100" bash experiments/carga_streaming.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
NIVELES=${NIVELES:-"50 200 500 1000"}
SEG=${SEG:-60}
OUT=results/experimentos
mkdir -p "$OUT/logs"
JOBLOG=$OUT/logs/streaming_carga.log
NIVLOG=$OUT/streaming_niveles.csv
echo "nivel_ev_s,inicio_utc,fin_utc" > "$NIVLOG"

n=$(echo $NIVELES | wc -w)
DUR=$(( n * SEG + 150 ))   # tiempo total del job: todos los niveles + margen para cerrar ventanas
docker compose exec -T namenode hdfs dfs -rm -r -f -skipTrash /exp/streaming /exp/checkpoints > /dev/null 2>&1 || true

# El job lee desde earliest: el primer microbatch trae el historial del topic, por eso se espera 60 s antes de subir la carga
docker compose exec -T jupyter spark-submit --conf spark.ui.showConsoleProgress=false /workspace/streaming/job_streaming.py --duracion "$DUR" \
  --base /exp/streaming --checkpoints /exp/checkpoints > "$JOBLOG" 2>&1 &
JOB=$!
sleep 60   # arranque del job (primer microbatch con el historial del topic)

for t in $NIVELES; do
  echo "== Nivel $t ev/s durante $SEG s"
  ini=$(date -u +%Y-%m-%dT%H:%M:%S)
  docker compose exec -T jupyter python3 /workspace/scripts/productor.py --tasa "$t" --duracion "$SEG" \
    > "$OUT/logs/productor_${t}.log" 2>&1
  echo "$t,$ini,$(date -u +%Y-%m-%dT%H:%M:%S)" >> "$NIVLOG"
  grep "Resumen" "$OUT/logs/productor_${t}.log" || true
done
wait "$JOB" || true
grep -oE '\[(alertas|ventanas)\] batch=.*' "$JOBLOG" > "$OUT/streaming_progreso.txt" || true
docker compose exec -T namenode hdfs dfs -rm -r -f -skipTrash /exp > /dev/null 2>&1 || true
echo "Listo: $OUT/streaming_progreso.txt y $NIVLOG"
