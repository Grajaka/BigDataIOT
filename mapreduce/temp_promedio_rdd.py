"""Indicador con MapReduce sobre RDD [4.4]: temperatura promedio por región y día.

Se calcula dos veces sobre los mismos registros (la zona processed, ya validada y
deduplicada por el job batch): con map + reduceByKey sobre un RDD y con groupBy + avg
sobre un DataFrame. Luego se comparan grupo por grupo.

Uso (después de batch/job_batch.py):
    docker compose exec jupyter spark-submit /workspace/mapreduce/temp_promedio_rdd.py
"""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENTRADA = "/datos/processed/sensores"
SALIDA = "/datos/results/batch/temp_promedio_rdd"

spark = SparkSession.builder.appName("gdm-mapreduce-rdd").getOrCreate()
sc = spark.sparkContext
validos = spark.read.parquet(ENTRADA)

# ---------- Versión MapReduce (RDD) ----------
filas = validos.select("region", "fecha", "temperature").rdd

# MAP: cada registro emite (clave, valor) = ((región, día), (temperatura, 1))
pares = filas.map(lambda r: ((r.region, str(r.fecha)), (r.temperature, 1)))

# SHUFFLE + REDUCE: reduceByKey junta todos los pares de la misma clave y los suma de a dos.
# Se suman (suma, conteo) y no promedios, porque el promedio de promedios no da el promedio.
sumas = pares.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))

# Paso final por clave: promedio = suma / conteo
promedios = sumas.mapValues(lambda s: (s[0] / s[1], s[1]))

print("Linaje del RDD (el salto de indentación marca el shuffle):")
print(promedios.toDebugString().decode())
print(f"Particiones: entrada={filas.getNumPartitions()}  después del shuffle={promedios.getNumPartitions()}")

rdd_df = promedios.map(lambda kv: (kv[0][0], kv[0][1], kv[1][0], kv[1][1])) \
                  .toDF(["region", "fecha", "temp_promedio_rdd", "mediciones_rdd"])

# ---------- Versión DataFrame (misma entrada, misma agrupación) ----------
df = (validos.groupBy("region", F.col("fecha").cast("string").alias("fecha"))
             .agg(F.avg("temperature").alias("temp_promedio_df"), F.count("*").alias("mediciones_df")))

# ---------- Comparación ----------
comp = rdd_df.join(df, ["region", "fecha"], "full_outer")
diferentes = comp.filter(
    F.col("temp_promedio_rdd").isNull() | F.col("temp_promedio_df").isNull()
    | (F.abs(F.col("temp_promedio_rdd") - F.col("temp_promedio_df")) > 1e-9)
    | (F.col("mediciones_rdd") != F.col("mediciones_df")))

print(f"Grupos RDD: {rdd_df.count()}  Grupos DataFrame: {df.count()}  Diferencias: {diferentes.count()}")
comp.orderBy("region", "fecha").show(5)

rdd_df.coalesce(1).write.mode("overwrite").parquet(SALIDA)

# ---------- Planes de Catalyst para la versión DataFrame ----------
# extended muestra los 4 planes: lógico analizado (parsed y analyzed), lógico optimizado y físico (el que se ejecuta)
print("Planes de Catalyst (DataFrame):")
df.explain(mode="extended")

# ---------- Tiempos: RDD vs DataFrame sobre la misma entrada en caché ----------
base = validos.select("region", "fecha", "temperature").cache()
base.count()   # acción que llena la caché: ninguna versión paga la lectura de HDFS
print("Ronda | RDD (s) | DataFrame (s)")
for ronda in range(1, 4):
    t = time.perf_counter()
    (base.rdd.map(lambda r: ((r.region, str(r.fecha)), (r.temperature, 1)))
             .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
             .mapValues(lambda s: s[0] / s[1]).collect())
    t_rdd = time.perf_counter() - t
    t = time.perf_counter()
    base.groupBy("region", "fecha").agg(F.avg("temperature")).collect()
    t_df = time.perf_counter() - t
    print(f"  {ronda}   | {t_rdd:7.2f} | {t_df:7.2f}   (RDD {t_rdd / t_df:.1f} veces más lento)")
spark.stop()
