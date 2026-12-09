# GDM IoT · Proyecto integrador (Examen de validación)

Plataforma contenerizada para mediciones de sensores IoT agroindustriales (temperatura, humedad del aire,
humedad del suelo, batería). Implementa una **arquitectura Lambda**: una capa batch sobre el histórico en
HDFS con Spark y una capa de velocidad con Kafka y Spark Structured Streaming, sobre un clúster de
Docker Compose con HDFS (1 NameNode, 2 DataNodes, replicación 2), Spark (1 Master, 2 Workers), Kafka y Jupyter.

- Diagrama interactivo: [`docs/arquitectura.html`](docs/arquitectura.html) (descripción en [`docs/arquitectura.md`](docs/arquitectura.md))
- Informe técnico: [`docs/informe_tecnico.md`](docs/informe_tecnico.md)
- Reglas de calidad: [`docs/reglas_calidad.md`](docs/reglas_calidad.md) · Entorno de medición: [`docs/entorno.md`](docs/entorno.md)

## Requisitos

| Elemento | Mínimo probado |
|---|---|
| Docker Desktop / Engine | 29.x con Docker Compose v2 (probado con Compose 5.8) |
| Memoria asignada a Docker | 8 GB (recomendado 10 GB) |
| CPU asignadas a Docker | 6 |
| Disco libre | 20 GB |
| Shell | Bash (en Windows: Git Bash) |

## Versiones

| Servicio | Imagen |
|---|---|
| HDFS (NameNode, 2 DataNodes) | `apache/hadoop:3.4.2` + `docker/hadoop/Dockerfile` |
| Spark (Master, 2 Workers, History) y JupyterLab | `apache/spark:3.5.10-java17-python3` + `docker/spark/Dockerfile` (conector Kafka y librerías Python) |
| Kafka (1 broker, KRaft) | `apache/kafka:4.3.2` |

## 1. Despliegue

```bash
cp .env.example .env        # opcional: recursos de los Workers, topic, particiones
scripts/start.sh            # construye y levanta todo (2 Workers); NO_BUILD=1 si ya están las imágenes
scripts/check.sh            # verifica contenedores, HDFS, Spark y Kafka
scripts/stop.sh             # detiene conservando los datos
scripts/stop.sh --purge     # borra contenedores y volúmenes (HDFS, Kafka, eventos de Spark)
```

`scripts/start.sh --workers 1` levanta un solo Worker (escenario A de los experimentos).

## 2. Interfaces web

| Interfaz | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| DataNodes | http://localhost:9864 y http://localhost:9865 |
| Spark Master | http://localhost:8080 |
| Spark Workers | http://localhost:8081 y http://localhost:8082 |
| Spark aplicación (mientras corre un job) | http://localhost:4040 |
| Spark History Server | http://localhost:18080 |
| JupyterLab (sin token, solo uso local) | http://localhost:8888 |
| Kafka desde el host | localhost:29092 (dentro de la red: kafka:9092) |

## 3. Ejecución paso a paso

Todos los comandos se ejecutan desde la raíz del repositorio. Los programas Python corren dentro del
contenedor `jupyter`, que tiene el cliente de Spark, el de HDFS (vía Spark) y el de Kafka.

| # | Paso | Comando | Resultado |
|---|---|---|---|
| 1 | Verificar ejecución distribuida | `docker compose exec jupyter spark-submit /workspace/scripts/smoke_distributed.py` | `master = spark://spark-master:7077`, tareas en los 2 Workers |
| 2 | Generar e ingerir el histórico (1M + 2 % de duplicados) | `scripts/ingesta_hdfs.sh` | `/datos/raw/historico.csv` en HDFS, bloques de 32 MB, replicación 2 (log en `docs/evidencias/`) |
| 3 | Productor continuo a Kafka | `docker compose exec jupyter python3 /workspace/scripts/productor.py --tasa 20` | eventos JSON en el topic `iot-sensores` (3 particiones, clave = `device_id`) |
| 4 | Job batch | `docker compose exec jupyter spark-submit /workspace/batch/job_batch.py` | `/datos/processed` (Parquet por fecha), `/datos/rejected`, indicadores en `/datos/results/batch` |
| 5 | MapReduce sobre RDD | `docker compose exec jupyter spark-submit /workspace/mapreduce/temp_promedio_rdd.py` y `.../criticos_rdd.py` | mismo resultado que el DataFrame (0 diferencias), tiempos RDD vs DataFrame y planes de Catalyst |
| 6 | Evidencia de la Spark UI | `docker compose exec jupyter python3 /workspace/scripts/evidencia_spark.py` | ejecutores, etapas, shuffle y tareas por Worker |
| 7 | Streaming con alertas y ventanas | `docker compose exec jupyter spark-submit /workspace/streaming/job_streaming.py --consola` (con el productor corriendo) | alertas en `/datos/results/streaming/alertas`, ventanas de 1 min en `.../ventanas`, checkpoints en `/checkpoints` |
| 8 | Consultas SQL sobre los resultados | abrir `notebooks/consultas_resultados.ipynb` en JupyterLab | indicadores, JOIN, partition pruning |
| 9 | Persistencia | `scripts/prueba_persistencia.sh` | `RESULTADO: OK` (HDFS y Kafka idénticos tras `down` + `up`) |
| 10 | Experimentos A/B/C | `bash experiments/run.sh` y luego `docker compose exec jupyter python3 /workspace/experiments/analizar.py` | `results/experimentos/resumen.md`, CSV y gráficas |
| 11 | Carga del streaming | `bash experiments/carga_streaming.sh` | capacidad del streaming por nivel (50 a 1000 ev/s) |
| 12 | Pruebas de fallos | `bash scripts/pruebas_fallos.sh` | `docs/evidencias/AAAAMMDD_fallos.log` con antes, durante y después |

Umbrales de alerta (por defecto): temperatura > 35 °C, humedad del suelo < 20 %, batería < 15 %.
Se cambian con `--temp-max`, `--suelo-min` y `--bateria-min`; la ventana con `--ventana` y el watermark con `--watermark`.

## 4. Verificar

```bash
scripts/check.sh                                                     # salud de todo el clúster
docker compose exec namenode hdfs dfs -ls -R /datos/results          # salidas batch y streaming
docker compose exec namenode hdfs fsck /datos/raw/historico.csv -files -blocks -locations
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic iot-sensores
```

## 5. Regenerar los datos

Los datos crudos no se suben al repositorio; se regeneran de forma determinista con la semilla:

```bash
docker compose exec jupyter python3 /workspace/scripts/generador.py --registros 1000000 --semilla 42 --salida /workspace/data/raw/historico.csv
REGISTROS=5000000 scripts/ingesta_hdfs.sh      # histórico de 5M para el escenario C (necesita ~3,5 GB de RAM)
```

En `data/sample/` hay una muestra de 1.000 registros (más 20 duplicados) con su resumen, para revisar el formato.

## 6. Estructura

| Carpeta | Contenido |
|---|---|
| `compose.yaml`, `docker/`, `config/` | Infraestructura, Dockerfiles y configuraciones (Hadoop, Spark) |
| `scripts/` | Arranque, verificación, generador, productor, ingesta, persistencia, fallos, evidencias |
| `common/` | Esquema y reglas de calidad compartidas por batch y streaming |
| `batch/`, `mapreduce/`, `streaming/` | Flujos de procesamiento |
| `notebooks/` | Consultas SQL sobre los resultados |
| `experiments/`, `results/` | Procedimientos y resultados de los experimentos |
| `docs/` | Diagrama, informe técnico, reglas de calidad, entorno, fuentes y evidencias |

## 7. Limitaciones conocidas

- Kafka tiene un solo broker (factor de replicación 1): es punto único de falla del streaming.
- El NameNode no tiene alta disponibilidad: si cae, HDFS deja de responder hasta que vuelve (los datos se conservan en su volumen).
- Con 2 DataNodes y replicación 2, al caer uno los bloques quedan sub-replicados hasta que regresa: no hay un tercer nodo donde re-replicar.
- Todos los contenedores comparten una sola máquina física: el speedup medido está limitado por sus núcleos y su disco.
- `compose.yaml` fija `name: gdm-iot` y la red `gdm-net`: no se pueden levantar dos copias del proyecto a la vez en el mismo equipo, porque compartirían volúmenes y red. Para una segunda copia, usar otro `COMPOSE_PROJECT_NAME` y otra red.
