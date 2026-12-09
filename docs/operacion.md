# Operación: monitoreo, mantenimiento, recuperación y escalamiento [4.7]

Procedimientos para operar el clúster. Las pruebas que los respaldan están en `scripts/pruebas_fallos.sh`
y `scripts/prueba_persistencia.sh`; su evidencia, en `docs/evidencias/`.

## 1. Monitoreo

| Qué vigilar | Dónde | Señal de alerta |
|---|---|---|
| Contenedores y healthchecks | `scripts/check.sh`, `docker compose ps` | un servicio `unhealthy` o `exited` |
| DataNodes vivos, capacidad | http://localhost:9870 (Datanodes), `hdfs dfsadmin -report` | `Live datanodes` < 2, disco > 80 % |
| Salud de los bloques | `hdfs fsck /datos` | `Under-replicated`, `Missing` o `Corrupt` > 0 |
| Workers y núcleos libres | http://localhost:8080 | un Worker `DEAD`, aplicaciones `WAITING` |
| Jobs terminados (etapas, shuffle, tareas fallidas) | http://localhost:18080, `scripts/evidencia_spark.py` | tareas fallidas, etapas reintentadas |
| Streaming | log del job: `[alertas] batch= … entrada= proceso= duración=` | `proceso/s` < `entrada/s` o `duración` > trigger (10 s): se acumula atraso |
| Kafka | `kafka-get-offsets.sh`, `kafka-consumer-groups.sh` | offsets que no avanzan, broker sin responder |
| Recursos | `docker stats` | memoria cerca del límite del contenedor (riesgo de OOM, código 137) |

## 2. Mantenimiento

- **Detener sin perder datos:** `scripts/stop.sh` (o `docker compose down` sin `-v`). Los datos viven en volúmenes con nombre (HDFS, Kafka, eventos de Spark).
- **Borrar todo:** `scripts/stop.sh --purge` elimina volúmenes: se pierde HDFS, el topic y los checkpoints.
- **Retención de Kafka:** 168 h (`KAFKA_LOG_RETENTION_HOURS`). Pasado ese tiempo los eventos se borran; un streaming detenido más de 7 días no podría reanudar desde su offset.
- **Limpieza de salidas de prueba:** los experimentos y las pruebas escriben en `/exp` y lo borran al final.
- **Checkpoints:** borrar `/checkpoints/<consulta>` reinicia esa consulta desde `earliest` (reprocesa todo el topic). Solo se hace a propósito.
- **Actualizar imágenes:** cambiar la versión en `docker/*/Dockerfile`, `scripts/start.sh` (construye) y repetir `scripts/check.sh`.

## 3. Recuperación

| Falla | Qué pasa | Cómo se recupera | Probado |
|---|---|---|---|
| Cae un DataNode | Las lecturas usan la otra réplica (el cliente reintenta y descarta el nodo). Las escrituras nuevas quedan con 1 réplica | `docker compose start datanode2`; envía su block report y el NameNode completa las réplicas | Prueba 1 |
| Cae un Worker durante un job | El Master lo marca perdido; el driver relanza sus tareas en el otro Worker. El job termina, más lento | `docker compose start spark-worker-2`; se registra solo en el Master | Prueba 2 |
| Se detiene el streaming | Kafka conserva los eventos; el checkpoint guarda el último offset procesado y el estado de las ventanas | volver a lanzar el job con el mismo `--checkpoints`: continúa en el batch siguiente, sin perder ni duplicar | Prueba 3 |
| Reinicio completo | Contenedores nuevos, mismos volúmenes | `scripts/start.sh`; esperar `hdfs dfsadmin -safemode wait` | Prueba 4 / persistencia |
| Cae el NameNode | HDFS no responde (lecturas y escrituras fallan); los bloques siguen en los DataNodes | `docker compose start namenode`: carga fsimage + edit log desde su volumen y sale de safe mode | Documentado |
| Cae Kafka | El productor reintenta y falla; el streaming se detiene por error de la fuente | `docker compose start kafka` y relanzar el streaming (retoma por checkpoint) | Documentado |
| Cae el Master de Spark | No se aceptan aplicaciones nuevas; los Workers pierden su registro | `docker compose start spark-master`; los Workers se vuelven a registrar | Documentado |

## 4. Escalamiento

- **Más Workers:** añadir un servicio `spark-worker-3` en `compose.yaml` (copia del ancla de los Workers) o `docker compose up -d --scale` si se quitan los nombres fijos. El Master reparte las tareas sin cambiar el código.
- **Más DataNodes:** añadir `datanode3` con su volumen; permite re-replicar cuando cae uno y subir la replicación a 3.
- **Más paralelismo en Kafka:** subir las particiones (`kafka-topics.sh --alter --partitions 6`). Las tareas de lectura del streaming son una por partición. Cambiar las particiones altera qué partición recibe cada `device_id` (hash de la clave), pero el orden se sigue respetando por dispositivo a partir de ese momento.
- **Recursos por Worker:** `SPARK_WORKER_CORES` y `SPARK_WORKER_MEMORY` en `.env` (constantes en los experimentos para comparar solo el número de Workers).
- En una máquina, más contenedores no dan más núcleos: el escalamiento real es horizontal, en varias máquinas.

## 5. Puntos únicos de falla

| Componente | Por qué | Mitigación en producción |
|---|---|---|
| NameNode | Uno solo, sin Standby | HDFS HA: NameNode activo + standby con JournalNodes y ZooKeeper |
| Broker de Kafka | Un broker, replicación 1 | 3 brokers, `replication.factor=3`, `min.insync.replicas=2` |
| Spark Master | Uno solo | Masters en standby con ZooKeeper, o YARN / Kubernetes |
| Máquina física | Todo corre en el mismo equipo | Nodos en varias máquinas |

## 6. Límites observados

- Con 2 DataNodes y replicación 2, al caer uno no hay dónde re-replicar: el clúster queda sub-replicado hasta que vuelve.
- La primera lectura tras caer un DataNode tarda más (el cliente espera el timeout de conexión antes de pasar a la otra réplica).
- El generador necesita ~3,5 GB de RAM para 5M registros: más que el contenedor `jupyter` (2 GB). Se generó en un contenedor temporal de 5 GB.
- La capacidad del streaming y el speedup medidos están en `results/experimentos/resumen.md`.
