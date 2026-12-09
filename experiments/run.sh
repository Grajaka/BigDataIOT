#!/usr/bin/env bash
# Experimentos de rendimiento [4.6]: el mismo job batch en tres escenarios, REPS veces cada uno.
#   A: 1 Worker, 1.000.000 de registros   B: 2 Workers, 1.000.000   C: 2 Workers, 5.000.000
# Recursos por Worker constantes (2 núcleos, 1 GB por executor, ver config/spark/spark-defaults.conf).
# Mide: tiempo total (resumen del job), CPU y memoria de los Workers (docker stats cada ~2 s).
# Salidas: results/experimentos/corridas.csv, results/experimentos/docker_stats.csv y un log por corrida.
# Uso:  bash experiments/run.sh            (3 repeticiones)
#       REPS=1 bash experiments/run.sh     (prueba rápida)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
REPS=${REPS:-3}
OUT=results/experimentos
mkdir -p "$OUT/logs"
CORRIDAS=$OUT/corridas.csv
STATS=$OUT/docker_stats.csv
[ -f "$CORRIDAS" ] || echo "escenario,repeticion,workers,registros,entrada,inicio_utc,fin_utc,segundos,leidos,validos" > "$CORRIDAS"
[ -f "$STATS" ] || echo "escenario,repeticion,momento_utc,contenedor,cpu_pct,memoria" > "$STATS"

# 1. Datos: el histórico de 5M para el escenario C (el de 1M ya está en HDFS)
if ! docker compose exec -T namenode hdfs dfs -test -e /datos/raw/historico_5000000.csv; then
  if [ ! -f data/raw/historico_5000000.csv ]; then
    # El generador necesita ~3,5 GB para 5M filas y el contenedor jupyter tiene 2 GB: se usa un
    # contenedor temporal con la misma imagen y 5 GB. pwd -W da la ruta de Windows en Git Bash.
    echo "== Generando el histórico de 5.000.000 de registros (contenedor temporal de 5 GB)"
    docker run --rm -m 5g -v "$(pwd -W 2>/dev/null || pwd)":/workspace gdm/spark:3.5.10 \
      python3 /workspace/scripts/generador.py --registros 5000000 \
      --salida /workspace/data/raw/historico_5000000.csv > "$OUT/logs/generador_5M.log" 2>&1
  fi
  echo "== Subiendo el histórico de 5M a HDFS"
  REGISTROS=5000000 bash scripts/ingesta_hdfs.sh > "$OUT/logs/ingesta_5M.log" 2>&1
fi
docker compose exec -T namenode hdfs dfs -test -e /datos/raw/historico.csv || bash scripts/ingesta_hdfs.sh > "$OUT/logs/ingesta_1M.log" 2>&1

muestrear() {   # muestrea CPU y memoria de los Workers mientras corre el job
  while true; do
    docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
      | grep spark-worker | sed "s/^/$1,$2,$(date -u +%H:%M:%S),/; s/%//" >> "$STATS" || true
    sleep 1
  done
}

correr() {   # correr ESCENARIO WORKERS REGISTROS ENTRADA
  local esc=$1 workers=$2 registros=$3 entrada=$4
  echo "== Escenario $esc: $workers Worker(s), $registros registros"
  NO_BUILD=1 bash scripts/start.sh --workers "$workers" > /dev/null 2>&1
  sleep 10   # deja que los Workers se registren en el Master
  for r in $(seq 1 "$REPS"); do
    local log="$OUT/logs/${esc}_${r}.log" ini fin
    ini=$(date -u +%Y-%m-%dT%H:%M:%S)
    muestrear "$esc" "$r" & local pid=$!
    docker compose exec -T jupyter spark-submit /workspace/batch/job_batch.py \
      --entrada "$entrada" --base "/exp/$esc" > "$log" 2>&1
    kill "$pid" 2>/dev/null || true
    fin=$(date -u +%Y-%m-%dT%H:%M:%S)
    local seg leidos validos
    seg=$(grep -o '"segundos": [0-9.]*' "$log" | grep -o '[0-9.]*$')
    leidos=$(grep -o '"leidos": [0-9]*' "$log" | grep -o '[0-9]*$')
    validos=$(grep -o '"validos": [0-9]*' "$log" | grep -o '[0-9]*$')
    echo "$esc,$r,$workers,$registros,$entrada,$ini,$fin,$seg,$leidos,$validos" >> "$CORRIDAS"
    echo "   repetición $r: $seg s"
  done
}

correr A 1 1000000 /datos/raw/historico.csv
correr B 2 1000000 /datos/raw/historico.csv
correr C 2 5000000 /datos/raw/historico_5000000.csv
docker compose exec -T namenode hdfs dfs -rm -r -f -skipTrash /exp > /dev/null   # salidas de prueba
echo "Listo: $CORRIDAS"
