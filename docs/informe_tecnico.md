# Informe técnico · Plataforma de datos masivos para sensores IoT agroindustriales

Examen de validación · Gestión de Datos Masivos · Diciembre de 2026

## 1. Objetivo

Construir y evaluar una plataforma reproducible que reciba mediciones de sensores agroindustriales
(temperatura, humedad del aire y del suelo, batería, protocolo, región), las almacene de forma distribuida,
calcule indicadores históricos, detecte condiciones críticas casi en tiempo real y resista fallos de sus nodos.

## 2. Arquitectura

Arquitectura **Lambda** sobre Docker Compose (diagrama interactivo en `docs/arquitectura.html`):

| Capa | Componentes | Función |
|---|---|---|
| Ingesta | Generador histórico (CSV), productor continuo (JSON) | Datos con errores controlados: faltantes, fuera de rango, duplicados, tardíos |
| Almacenamiento | HDFS: 1 NameNode + 2 DataNodes, bloques de 32 MB, replicación 2 | Histórico crudo, procesado (Parquet por fecha), rechazados y resultados |
| Mensajería | Kafka 4.3 (KRaft), topic `iot-sensores`, 3 particiones, clave `device_id` | Desacopla productor y consumidor; conserva el orden por dispositivo; retención 7 días |
| Capa batch | Spark 3.5: Master + 2 Workers (2 núcleos y 2 GB cada uno) | Limpieza, validación e indicadores; un indicador con MapReduce sobre RDD |
| Capa de velocidad | Spark Structured Streaming | Alertas por umbral y promedios en ventanas de 1 min con watermark de 2 min |
| Servicio y exploración | Parquet en HDFS, Jupyter (SQL), Spark History Server | Consulta de resultados y evidencia de ejecución |

**Decisiones principales**

- *Lambda y no Kappa*: el examen pide indicadores sobre un histórico de 1M a 5M de registros y alertas en
  línea; la capa batch recalcula con todo el histórico y la de velocidad da resultados inmediatos.
  Ambas capas usan el **mismo módulo de reglas** (`common/`), así una medición se clasifica igual en las dos.
- *Bloques de 32 MB*: con el histórico de ~93 MB se obtienen 3 bloques, para que la distribución y la
  replicación sean visibles con 2 DataNodes (con 128 MB sería un solo bloque).
- *Esquema explícito*: se lee todo como texto y se tipa con reglas propias; un valor inválido queda
  registrado con su motivo en lugar de convertirse en nulo silenciosamente.
- *Parquet particionado por fecha*: columnar y comprimido; las consultas por día leen solo su carpeta (partition pruning).
- *Clave de Kafka = `device_id`*: todas las mediciones de un sensor van a la misma partición y conservan su orden.

**Configuración relevante**

| Parámetro | Valor | Dónde |
|---|---|---|
| `dfs.replication` / `dfs.blocksize` | 2 / 32 MB | `config/hadoop.env` y `scripts/ingesta_hdfs.sh` (`-D dfs.blocksize`) |
| Núcleos y memoria por Worker | 2 / 2 GB (executor 1 GB) | `.env`, `config/spark/spark-defaults.conf` |
| `spark.sql.shuffle.partitions` | 12 | idem |
| Particiones y retención de Kafka | 3 / 168 h | `.env`, `compose.yaml` |
| Trigger / ventana / watermark del streaming | 10 s / 1 min / 2 min | argumentos de `job_streaming.py` |
| Límites de memoria por contenedor | `mem_limit` de cada servicio | `compose.yaml` |



## 6. Diagrama

```mermaid
flowchart LR
  subgraph Fuentes
    G[Generador histórico]
    P[Productor continuo]
  end
  subgraph Ingesta
    I[Script de carga HDFS]
    K[(Kafka topic\nmultipartición)]
  end
  subgraph HDFS[HDFS · NN + 2 DN · rep 2]
    RAW[/raw/]
    PROC[/processed/ Parquet/]
    RES[/results/]
    CK[/checkpoints/]
  end
  subgraph Spark[Spark · Master + 2 Workers]
    B[Job batch\nDataFrame + RDD]
    S[Structured Streaming\nalertas + ventanas 1 min]
  end
  Q[JupyterLab · Spark SQL]
  M[Monitoreo: UI HDFS, UI Spark, logs]
  G --> I --> RAW --> B --> PROC
  B --> RES
  P --> K --> S --> RES
  S --> CK
  RES --> Q
  PROC --> Q
  M -.-> HDFS
  M -.-> Spark
  M -.-> K
  ```

## 3. Datos y calidad

El generador produce 1.000.000 de registros con semilla fija (reproducibles) y agrega 2 % de duplicados,
1 % de faltantes y 2 % de valores fuera de rango. Reglas (detalle en `docs/reglas_calidad.md`):
campos obligatorios, rangos físicos por variable, protocolo dentro del catálogo y timestamp válido.

| Etapa | Registros |
|---|---|
| Leídos | 1.020.000 |
| Tras eliminar duplicados | 1.000.022 |
| Válidos | 970.211 (97,0 %) |
| Rechazados (con motivo) | 29.811 |
| Críticos (temp > 35 °C, suelo < 20 % o batería < 15 %) | 131.580 |

## 4. Almacenamiento en HDFS

El histórico se sube con `scripts/ingesta_hdfs.sh` a `/datos/raw`. `hdfs fsck` confirma 3 bloques,
replicación media 2,0 y una réplica de cada bloque en cada DataNode. La prueba de persistencia
(`docker compose down` sin `-v` y `up`) reproduce el mismo checksum, el mismo número de archivos y los
mismos offsets de Kafka: los datos viven en volúmenes con nombre, no en los contenedores.

## 5. Procesamiento batch

`batch/job_batch.py` lee el CSV con esquema explícito, deduplica por `event_id`, tipa, valida y guarda:
procesado en Parquet particionado por fecha, rechazados con sus motivos, y cinco indicadores:
clima por región y día, mediciones válidas por dispositivo, inválidas por región, eventos críticos por
región y día, y registros afectados por cada regla. Las agregaciones usan `groupBy`, que Spark ejecuta
con agregación parcial en cada partición (combiner) antes del shuffle.

## 6. MapReduce sobre RDD frente a DataFrame

Dos indicadores se implementaron también con el patrón MapReduce explícito (`map` a pares clave-valor,
`reduceByKey`, `mapValues`): temperatura promedio por región y día, y eventos críticos por región y día.
Ambos coinciden exactamente con la versión DataFrame (180 grupos, 0 diferencias).

| Aspecto | RDD (MapReduce) | DataFrame |
|---|---|---|
| Tiempo (datos en caché, 3 rondas) | ~3 s | ~0,3 s |
| Optimización | Ninguna: se ejecuta lo escrito | Catalyst (column pruning, plan físico) + Tungsten |
| Ejecución | Cada fila pasa de la JVM a Python y vuelve | Todo en la JVM |
| Shuffle | `reduceByKey` combina en el map (filtrar antes redujo los pares de 970.211 a 131.580) | `partial_avg` / `partial_count` antes del `Exchange` |

`df.explain(mode="extended")` muestra los planes parsed, analyzed, optimized y physical; la Spark UI y
`scripts/evidencia_spark.py` muestran las etapas separadas por el shuffle y las tareas repartidas entre los dos Workers.

## 7. Procesamiento en streaming

`streaming/job_streaming.py` consume el topic, aplica las mismas reglas y produce dos salidas en HDFS:
alertas (cada medición crítica con su tipo) y temperatura promedio por región en ventanas de 1 minuto
según el tiempo del evento. Usa watermark de 2 minutos (tolera eventos tardíos y limita el estado),
deduplicación dentro del watermark, sinks Parquet en modo append y un checkpoint por consulta.
Con el productor a 20 ev/s, cada microbatch de 10 s procesó ~200 eventos en 2 a 4 s.

Problema encontrado y resuelto: la primera versión unía dos ramas (con y sin `event_id`); la fuente se
leía dos veces y, como Spark toma el **mínimo** de los watermarks, la rama vacía lo dejaba en 1970 y
ninguna ventana se cerraba. Se reemplazó por una sola rama con la clave `coalesce(event_id, partición-offset)`.

## 8. Experimentos de rendimiento

**Metodología.** Mismo job batch (`batch/job_batch.py`) en los tres escenarios, lanzado por
`experiments/run.sh`; 3 repeticiones por escenario y se reporta la mediana. Equipo: AMD Ryzen 5 3500
(6 núcleos), 16 GB de RAM, Docker Desktop en Windows 11 (`docs/entorno.md`). Configuración constante:
1 executor por Worker con 2 núcleos y 1 GB (`spark.executor.cores 2`, `spark.executor.memory 1g`),
driver de 1 GB en el contenedor `jupyter`, `spark.sql.shuffle.partitions 12`, AQE activo (valor por
defecto de Spark 3.5). El DataFrame ya validado se guarda con `cache()` porque alimenta las dos zonas y
los cinco indicadores; sin caché el CSV se releería en cada escritura. La entrada es el CSV en HDFS
(3 bloques de 32 MB para 1M y 15 para 5M). El tiempo es el que mide el propio job (`resumen_ejecucion`);
CPU y memoria se muestrearon con `docker stats` cada ~2 s; tareas, etapas y shuffle se tomaron del
Spark History Server (API REST).

| Escenario | Workers | Registros | Corridas (s) | Mediana (s) | Registros/s |
|---|---|---|---|---|---|
| A | 1 | 1.000.000 | 38,7 · 38,3 · 40,5 | 38,7 | ~25.800 |
| B | 2 | 1.000.000 | 34,0 · 33,9 · 35,1 | 34,0 | ~29.400 |
| C | 2 | 5.000.000 | 60,3 · 59,6 · 58,1 | 59,6 | ~83.900 |

- **Speedup A/B = 38,7 / 34,0 = 1,14**; **eficiencia = 1,14 / 2 = 0,57**. Duplicar los Workers redujo el
  tiempo solo un 12 %: buena parte del job no se paraleliza (arranque de la aplicación y de los executors,
  planificación, lectura del CSV y escritura de resultados pequeños con `coalesce(1)`), y los dos Workers
  comparten los 6 núcleos y el disco del mismo equipo (ley de Amdahl).
- **B frente a C (incremento de volumen, no speedup):** 5 veces más datos tomaron 1,75 veces el tiempo.
  El costo fijo se reparte entre más registros, por eso el rendimiento sube de ~29.400 a ~83.900 registros/s.
- Variación entre repeticiones menor al 6 %: las medianas son representativas.

**Tareas, etapas y shuffle por escenario** (History Server; iguales en las 3 repeticiones):

| Escenario | Executors | Jobs | Stages ejecutadas | Tareas | Shuffle write / read |
|---|---|---|---|---|---|
| A | 1 | 26 | 26 (las demás *skipped*, reutilizan shuffle o caché) | 173 | 131,7 MB |
| B | 2 | 26 | 26 | 202 | 132,8 MB |
| C | 2 | 26 | 26 | 202 | 654,7 MB |

El plan es el mismo en los tres escenarios (26 jobs, uno por acción de escritura o conteo). B tiene más
tareas que A con los mismos datos porque Spark divide el CSV según los núcleos disponibles (más núcleos,
fragmentos más pequeños). El shuffle crece en proporción al volumen (~5 veces de B a C), igual que los
datos. La métrica de *input* de la API (≈1.100 MB para un CSV de 93 MB) suma también las lecturas del
DataFrame en caché, por eso es mucho mayor que el archivo.
- CPU por Worker: promedio 107-147 % y picos de ~200 % (los 2 núcleos llenos); memoria máxima de
  1,0-1,3 GB por Worker con 1M y ~1,6 GB con 5M. Detalle y gráficas: `results/experimentos/resumen.md`,
  `tiempos_escenarios.png` y `streaming_carga.png`.

**Streaming bajo carga** (`experiments/carga_streaming.sh`, 60 s por nivel, trigger de 10 s):

| Nivel del productor | Microbatches | Entrada promedio | Proceso promedio | Duración prom. / máx. |
|---|---|---|---|---|
| 50 ev/s | 5 | 51 ev/s | 432 ev/s | 1,2 s / 1,4 s |
| 200 ev/s | 7 | 211 ev/s | 1.919 ev/s | 1,2 s / 1,9 s |
| 500 ev/s | 7 | 549 ev/s | 5.103 ev/s | 1,2 s / 1,9 s |
| 1000 ev/s | 5 | 1.019 ev/s | 8.893 ev/s | 1,2 s / 1,7 s |

En todos los niveles la tasa de proceso superó la de entrada y ningún microbatch se acercó al trigger de
10 s: el streaming no acumuló atraso. El costo por microbatch es casi fijo (planificación y escritura de
archivos Parquet pequeños), por lo que el cuello de botella previsible es la cantidad de archivos pequeños
en HDFS, no la CPU. Optimizaciones propuestas: trigger más largo o compactación periódica de los Parquet
del streaming, más particiones en Kafka si la tasa crece y `maxOffsetsPerTrigger` para limitar el tamaño
del primer microbatch.

### Costos de almacenamiento y consulta

| Datos en HDFS | Tamaño lógico | Con replicación 2 |
|---|---|---|
| Histórico crudo CSV (1M + duplicados) | 92,7 MB | 185,3 MB |
| Histórico crudo CSV (5M) | 463,3 MB | 926,7 MB |
| Procesado en Parquet, 31 particiones por fecha | 28,7 MB | 57,3 MB |
| Rechazados (Parquet) | 1,1 MB | 2,1 MB |
| Resultados batch | 26,8 KB | 53,6 KB |
| Resultados streaming (alertas 274 archivos, ventanas 63) | 1,0 MB | 2,1 MB |
| Checkpoints del streaming | 0,3 MB | 0,7 MB |

- **Formato:** Parquet ocupa el 31 % del CSV (3,2 veces menos) por ser columnar y comprimido, y además
  permite leer solo las columnas usadas (column pruning) y solo las fechas pedidas (partition pruning).
  El crudo se conserva en CSV solo como zona de aterrizaje; las consultas se hacen sobre Parquet.
- **Replicación:** duplica el espacio (factor 2) a cambio de disponibilidad; con factor 3 se triplicaría.
- **Archivos pequeños:** el streaming escribe al menos un archivo por microbatch y por consulta
  (alertas: 274 archivos de ~3,5 KB). Cada archivo y bloque ocupa memoria en el NameNode y abre una tarea al
  consultarse, así que a largo plazo conviene compactarlos periódicamente o alargar el trigger.
- **Ciclo de vida:** el crudo puede borrarse o archivarse una vez procesado (se regenera con la semilla);
  Kafka retiene 7 días; los resultados agregados son diminutos y pueden conservarse indefinidamente.

## 9. Tolerancia a fallos

Evidencia en `docs/evidencias/*_fallos.log`; procedimientos en `docs/operacion.md`.

| Prueba | Antes | Durante | Después |
|---|---|---|---|
| Cae un DataNode | 2 DataNodes vivos, 0 bloques sub-replicados | Las 1.020.001 líneas se leyeron completas desde la otra réplica en 64 s (frente a 4 s), por el timeout de conexión al nodo caído. Un archivo escrito en ese momento quedó con 1 réplica viva (`Under-replicated`) | `start` del DataNode: 2 vivos, HEALTHY, lectura en 3 s; el archivo escrito con un nodo pasó a 2 réplicas |
| Cae un Worker durante el batch | 2 Workers | `docker kill` a los 25 s: el driver registra `Lost executor 1 on spark-worker-2` y 4 tareas `FetchFailed` (salida de shuffle perdida) que relanza en el otro Worker | Job terminado con código 0 en 48 s con los mismos conteos (1.020.000 leídos, 970.211 válidos); el Worker se reincorpora al iniciarlo |
| Reinicio del streaming | Batch 8 procesado; 33.188 alertas = 33.188 registros Kafka distintos | Job detenido mientras el productor enviaba 800 eventos | Con el mismo checkpoint el batch 9 trajo los 815 registros pendientes (800 + reenvíos duplicados del productor); 33.380 alertas = 33.380 registros distintos: sin pérdidas ni duplicados |
| Reinicio completo | Foto de HDFS (conteo, checksum, fsck) y offsets de Kafka | `docker compose down` sin `-v` y `up` | HEALTHY, 3 bloques, replicación 2,0, mismos offsets (39.211 / 37.645 / 37.130): RESULTADO OK |

## 10. Limitaciones y conclusiones

- Kafka (un broker), el NameNode y el Spark Master son puntos únicos de falla; en producción se usarían
  HDFS HA, 3 brokers con replicación 3 y Masters en standby.
- Con 2 DataNodes no hay re-replicación cuando cae uno.
- Todo corre en una sola máquina: el speedup está limitado por sus núcleos y su disco compartido.

**Conclusiones**

1. La plataforma cumple el ciclo completo: ingesta distribuida en HDFS con replicación 2, procesamiento
   batch y MapReduce sobre Spark distribuido, alertas y ventanas en streaming, y resultados consultables.
2. Compartir las reglas de calidad entre batch y streaming garantiza resultados coherentes en ambas capas.
3. El DataFrame fue ~10 veces más rápido que el RDD para el mismo cálculo gracias a Catalyst y Tungsten;
   el RDD sirve para entender MapReduce, pero no conviene en producción con PySpark.
4. En una sola máquina el escalamiento horizontal da poca ganancia (speedup 1,14); el beneficio de Spark
   aparece al crecer el volumen (5 veces los datos en 1,75 veces el tiempo) y al repartir en varios equipos.
5. La replicación de HDFS, el relanzamiento de tareas de Spark y los checkpoints de Structured Streaming
   permitieron recuperarse de cada fallo probado sin perder datos.

## 11. Fuentes y recursos externos

Documentación oficial y material del curso declarados en `docs/fuentes.md`. Se usaron asistentes de IA
como apoyo para redactar código y documentación; cada programa fue revisado y explicado parte por parte
antes de incorporarse al repositorio.

### Bibliografía consultada

1. Institución Universitaria Pascual Bravo. *Gestión de Datos Masivos* (presentación completa del curso, Línea de Profundización 2). Archivo `Gestion_Datos_Masivos(curso_completo).pdf`.
2. Tringham, J. (18 de noviembre de 2023). *Spark Concepts Simplified: Lazy Evaluation*. Medium. https://medium.com/@john_tringham/spark-concepts-simplified-lazy-evaluation-d398891e0568
3. CodeLucky. *HDFS Explained: A Beginner's Guide to Hadoop Distributed File System* [Video]. YouTube. https://www.youtube.com/watch?v=LukVrK449UE
4. BigDataElearning. *RDD vs Dataframe vs Dataset* [Video]. YouTube. https://www.youtube.com/watch?v=26zl50iNBp8
5. Byte Size Data Science. *012-Spark RDDs* [Video]. YouTube. https://www.youtube.com/watch?v=nH6C9vqtyYU
6. BigDataElearning. *Apache Spark RDD Basics: What is RDD, How to create an RDD* [Video]. YouTube. https://www.youtube.com/watch?v=NRo8TluH7KI
7. vutr. *Apache Spark in 4 Minutes: MapReduce, RDD, and In-Memory Processing Explained* [Video]. YouTube. https://www.youtube.com/watch?v=XrBTib7mHRc
8. CodeLucky. *Batch Processing Explained: MapReduce & Apache Spark for Big Data Beginners* [Video]. YouTube. https://www.youtube.com/watch?v=hm_vcACzGL4
