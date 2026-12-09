# Bitácora de evidencias

Registrar cada evidencia con fecha, fase, qué demuestra y el archivo (captura o log) en esta carpeta.
Nombrar archivos como `AAAAMMDD_faseN_descripcion.png` / `.log`.

| Fecha | Fase | Evidencia | Archivo |
|---|---|---|---|
| 2026-12-05 | 2 | `check.sh`: 9 contenedores arriba; HDFS con 2 DataNodes vivos y dfs.replication=2; Spark con 2 Workers ALIVE (2 núcleos / 2048 MB cada uno); topic `iot-sensores` con 3 particiones | `20261205_fase2_check.log` |
| 2026-12-05 | 2 | Prueba de humo distribuida: master `spark://spark-master:7077`, 120 000 registros en spark-worker-1 y 120 000 en spark-worker-2, escritura/lectura Parquet en HDFS (100 000 filas) | `20261205_fase2_smoke.log` |
