#!/usr/bin/env bash
# Pruebas de fallos [4.7]: cada prueba deja en el log el estado ANTES, DURANTE y DESPUÉS.
#   1. Cae un DataNode: los datos se siguen leyendo desde la otra réplica (replicación 2).
#   2. Cae un Worker en mitad del job batch: Spark relanza sus tareas en el Worker que queda.
#   3. Se detiene el streaming y se reanuda desde el checkpoint: sigue en el offset donde iba,
#      sin perder ni repetir registros de Kafka.
#   4. Reinicio completo del clúster: ver scripts/prueba_persistencia.sh (se llama al final).
# Escribe en /exp/fallos de HDFS (no toca los resultados reales) y lo borra al final.
# Salida: docs/evidencias/AAAAMMDD_fallos.log
# Uso:  bash scripts/pruebas_fallos.sh          (pruebas 1 a 4)
#       PRUEBAS="1 3" bash scripts/pruebas_fallos.sh
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
PRUEBAS=${PRUEBAS:-"1 2 3 4"}
EVID=docs/evidencias/$(date +%Y%m%d)_fallos.log
TMP=$(mktemp -d)
ARCHIVO=/datos/raw/historico.csv
mkdir -p docs/evidencias

dc() { docker compose "$@"; }
hdfs() { dc exec -T namenode hdfs "$@"; }
hora() { date '+%H:%M:%S'; }
titulo() { echo; echo "================ $* ($(hora))"; }
paso() { echo; echo "---- $* ($(hora))"; }
nodos() { hdfs dfsadmin -report 2>/dev/null | grep -E "^Live datanodes|^Dead datanodes|^Name:"; }
lectura() {   # lee el archivo completo desde HDFS y cuenta líneas: prueba que los bloques están disponibles
  # El cliente HDFS escribe sus avisos y trazas en la misma salida: solo se cuentan las filas CSV (11 campos)
  local t0=$SECONDS total datos
  hdfs dfs -cat "$ARCHIVO" > "$TMP/cat.out" 2>&1
  local log='^[0-9-]{10} [0-9:,]{8,12} (WARN|INFO|ERROR) '
  datos=$(grep -vE "$log" "$TMP/cat.out" | awk -F, 'NF == 11' | wc -l)
  total=$(wc -l < "$TMP/cat.out")
  echo "Lectura completa de $ARCHIVO: $datos líneas de datos en $((SECONDS - t0)) s"
  if [ "$total" -gt "$datos" ]; then
    echo "El cliente HDFS escribió $((total - datos)) líneas de avisos y trazas. Avisos:"
    grep -E "$log" "$TMP/cat.out" | sed -E 's/^.*(WARN|INFO|ERROR) +//' | cut -c1-110 | head -4
  fi
  rm -f "$TMP/cat.out"
}
salud() { hdfs fsck "$ARCHIVO" 2>/dev/null | grep -E "Under-replicated blocks|Missing blocks|Corrupt blocks|is (HEALTHY|CORRUPT)"; }

replica_1dn() { hdfs fsck /exp/fallos/escritura_1dn.txt -files -blocks 2>/dev/null | grep -oE "len=[0-9]+ (Live_repl|repl)=[0-9]+|Under-replicated blocks:.*"; }

prueba1() {
  titulo "PRUEBA 1: caída de un DataNode (datanode2)"
  paso "ANTES"; nodos; salud; lectura
  paso "DURANTE: docker compose stop datanode2"
  dc stop datanode2 >/dev/null 2>&1
  sleep 5
  echo "El NameNode tarda ~10 min en declarar muerto un DataNode sin heartbeat; mientras tanto el"
  echo "cliente HDFS falla al intentar datanode2 y lee la otra réplica de cada bloque desde datanode1."
  lectura
  paso "Escritura con un solo DataNode vivo (replicación configurada 2)"
  echo "prueba" | hdfs dfs -put -f - /exp/fallos/escritura_1dn.txt 2>&1 | grep -E "WARN|ERROR" | sed -E 's/^.*(WARN|ERROR) +//' | cut -c1-150
  hdfs dfs -stat "Archivo escrito; factor de replicación pedido %r" /exp/fallos/escritura_1dn.txt 2>&1
  hdfs fsck /exp/fallos/escritura_1dn.txt -files -blocks 2>/dev/null | grep -oE "len=[0-9]+ (Live_repl|repl)=[0-9]+|Under-replicated blocks:.*"
  paso "DESPUÉS: docker compose start datanode2"
  dc start datanode2 >/dev/null 2>&1
  sleep 20   # el DataNode se registra y envía su block report
  nodos; salud; lectura
  echo "Archivo escrito con un solo DataNode, recién vuelto datanode2:"
  replica_1dn
  echo "(el NameNode programa la segunda réplica en su monitor de redundancia; se revisa otra vez al final)"
}

prueba2() {
  titulo "PRUEBA 2: caída de un Worker en mitad del job batch"
  NO_BUILD=1 bash scripts/start.sh --workers 2 >/dev/null 2>&1; sleep 10
  paso "ANTES: Workers vivos"
  dc ps --format "{{.Name}} {{.State}}" spark-worker-1 spark-worker-2
  paso "DURANTE: se lanza job_batch y a los 25 s se mata spark-worker-2 (docker kill)"
  local t0=$SECONDS
  dc exec -T jupyter spark-submit --conf spark.ui.showConsoleProgress=false /workspace/batch/job_batch.py --base /exp/fallos/batch \
    > "$TMP/batch.log" 2>&1 &
  local job=$!
  sleep 25
  dc kill spark-worker-2 >/dev/null 2>&1; echo "spark-worker-2 detenido a las $(hora)"
  wait "$job"; local rc=$?
  echo "El job terminó con código $rc en $((SECONDS - t0)) s"
  echo "Eventos de executor perdido / tareas relanzadas en el log del driver:"
  grep -iE "Lost executor|Removing executor|Executor lost|Resubmitt|Lost task" "$TMP/batch.log" \
    | sed -E 's/^.*(WARN|ERROR|INFO) //' | sort | uniq -c | head -8
  echo "Resumen del job:"; grep -E '"(leidos|validos|invalidos|segundos)"' "$TMP/batch.log"
  paso "DESPUÉS: docker compose start spark-worker-2"
  dc start spark-worker-2 >/dev/null 2>&1; sleep 10
  dc ps --format "{{.Name}} {{.State}}" spark-worker-1 spark-worker-2
}

contar_alertas() {   # filas escritas por el sink de alertas y registros de Kafka distintos
  dc exec -T jupyter spark-sql --master "local[2]" --conf spark.ui.enabled=false -S -e \
    "SELECT count(*) AS filas, count(DISTINCT partition, offset) AS registros_kafka_distintos
     FROM parquet.\`/exp/fallos/streaming/alertas\`" 2>/dev/null | tail -1
}
streaming() {   # streaming SEGUNDOS LOG
  dc exec -T jupyter spark-submit --conf spark.ui.showConsoleProgress=false /workspace/streaming/job_streaming.py --duracion "$1" \
    --base /exp/fallos/streaming --checkpoints /exp/fallos/checkpoints > "$2" 2>&1
}

prueba3() {
  titulo "PRUEBA 3: detener el streaming y reanudarlo desde el checkpoint"
  paso "ANTES: primera ejecución (90 s) con el productor enviando 20 ev/s"
  streaming 90 "$TMP/st1.log" &
  local job=$!
  sleep 30
  dc exec -T jupyter python3 /workspace/scripts/productor.py --tasa 20 --duracion 50 --semilla 101 \
    > "$TMP/prod1.log" 2>&1
  wait "$job"
  grep -oE "\[alertas\] batch=.*" "$TMP/st1.log" | tail -3
  echo "Último batch: $(grep -oE "\[alertas\] batch=.*" "$TMP/st1.log" | tail -1 | grep -o 'batch=[0-9]*')"
  echo "Alertas en HDFS (filas | registros Kafka distintos): $(contar_alertas)"
  paso "DURANTE: job detenido; el productor sigue enviando 40 s (eventos que nadie consume)"
  dc exec -T jupyter python3 /workspace/scripts/productor.py --tasa 20 --duracion 40 --semilla 202 \
    > "$TMP/prod2.log" 2>&1
  grep "Resumen" "$TMP/prod2.log"
  paso "DESPUÉS: misma consulta, mismo checkpoint (60 s)"
  streaming 60 "$TMP/st2.log"
  echo "Primeros batches de la reanudación (el batchId continúa y el primero trae lo pendiente):"
  grep -oE "\[alertas\] batch=.*" "$TMP/st2.log" | head -3
  echo "Alertas en HDFS (filas | registros Kafka distintos): $(contar_alertas)"
  echo "Si filas = registros distintos, no hubo duplicados al reanudar (exactly-once del sink de archivos)."
}

prueba4() {
  titulo "PRUEBA 4: reinicio completo del clúster (docker compose down + up, sin -v)"
  bash scripts/prueba_persistencia.sh | tail -15
}

{
  echo "# Pruebas de fallos - $(date '+%Y-%m-%d %H:%M:%S')"
  hdfs dfs -rm -r -f -skipTrash /exp/fallos >/dev/null 2>&1
  hdfs dfs -mkdir -p /exp/fallos
  for p in $PRUEBAS; do "prueba$p"; done
  if [[ " $PRUEBAS " == *" 1 "* ]]; then
    titulo "PRUEBA 1 (revisión final): archivo escrito con un solo DataNode"
    for i in $(seq 1 24); do   # hasta 2 min más
      replica_1dn | grep -q "Live_repl=2" && break
      sleep 5
    done
    replica_1dn
  fi
  hdfs dfs -rm -r -f -skipTrash /exp/fallos >/dev/null 2>&1
  echo; echo "Fin: $(hora)"
} 2>&1 | tee "$EVID"
rm -rf "$TMP"
echo "Evidencia: $EVID"
