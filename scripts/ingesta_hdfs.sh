#!/usr/bin/env bash
# Ingesta del histórico a HDFS [4.3]: genera el archivo (si no existe), crea la estructura
# de carpetas, lo sube con replicación 2 y verifica bloques, réplicas y ubicación.
#
# Uso:  scripts/ingesta_hdfs.sh                 -> 1.000.000 de registros (historico.csv)
#       REGISTROS=5000000 scripts/ingesta_hdfs.sh -> 5.000.000 (historico_5000000.csv, escenario C)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1          # Git Bash en Windows: no convertir las rutas del contenedor

REGISTROS=${REGISTROS:-1000000}
BLOQUE=${BLOQUE:-33554432}         # 32 MB, para que el archivo ocupe varios bloques
if [ "$REGISTROS" = "1000000" ]; then NOMBRE=historico; else NOMBRE=historico_$REGISTROS; fi
LOCAL=data/raw/$NOMBRE.csv
DESTINO=/datos/raw/$NOMBRE.csv
EVID=docs/evidencias/$(date +%Y%m%d)_ingesta_$NOMBRE.log
hdfs() { docker compose exec -T namenode hdfs "$@"; }

echo "== 1. Generar $LOCAL ($REGISTROS registros)"
if [ -f "$LOCAL" ]; then
  echo "Ya existe, se reutiliza (bórrelo para regenerarlo)."
else
  docker compose exec -T jupyter mkdir -p /workspace/data/raw
  docker compose exec -T jupyter python3 /workspace/scripts/generador.py \
    --registros "$REGISTROS" --salida "/workspace/$LOCAL"
fi

echo "== 2. Estructura de carpetas en HDFS"
hdfs dfs -mkdir -p /datos/raw /datos/processed /datos/rejected \
                   /datos/results/batch /datos/results/streaming /checkpoints

echo "== 3. Subir a $DESTINO (bloques de $((BLOQUE / 1048576)) MB, replicación 2)"
# El archivo viaja por la entrada estándar ("-") hasta el cliente HDFS del NameNode;
# -f sobrescribe si ya existía, así la ingesta se puede repetir.
hdfs dfs -D dfs.blocksize="$BLOQUE" -D dfs.replication=2 -put -f - "$DESTINO" < "$LOCAL"
hdfs dfs -put -f - "${DESTINO%.csv}_resumen.json" < "data/raw/${NOMBRE}_resumen.json"

echo "== 4. Verificación (también se guarda en $EVID)"
{
  echo "# Ingesta $NOMBRE - $(date '+%Y-%m-%d %H:%M:%S')"
  echo; echo "## Tamaño local: $(wc -c < "$LOCAL") bytes, filas (con encabezado): $(wc -l < "$LOCAL")"
  echo; echo "## Estructura HDFS"; hdfs dfs -ls -R /datos
  echo; echo "## Replicación, tamaño de bloque y bytes"; hdfs dfs -stat "replicacion=%r bloque=%o bytes=%b" "$DESTINO"
  echo; echo "## Bloques y ubicación (fsck)"; hdfs fsck "$DESTINO" -files -blocks -locations
} 2>/dev/null | tee "$EVID"
