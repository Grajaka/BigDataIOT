"""Indicador con MapReduce sobre RDD [4.4]: eventos críticos por región y día,
con desglose por temperatura, suelo y batería.

Compara dos formas de hacer el Map (emitir ceros vs filtrar antes) y valida el
resultado contra el indicador que ya escribió el job batch en HDFS.

Uso (después de batch/job_batch.py):
    docker compose exec jupyter spark-submit /workspace/mapreduce/criticos_rdd.py
"""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENTRADA = "/datos/processed/sensores"
REFERENCIA = "/datos/results/batch/criticos_region_dia"   # escrito por batch/job_batch.py
SALIDA = "/datos/results/batch/criticos_rdd"

spark = SparkSession.builder.appName("gdm-mapreduce-criticos").getOrCreate()
filas = (spark.read.parquet(ENTRADA)
         .select("region", "fecha", "es_critico", "alerta_temperatura", "alerta_suelo", "alerta_bateria")
         .cache())
filas.count()   # llena la caché para que las dos variantes partan de lo mismo
rdd = filas.rdd
rdd.map(lambda r: 0).count()   # calentamiento: arranca los procesos Python de los executors antes de medir


def a_par(r):
    """MAP: ((región, día), (total, temperatura, suelo, batería)) con 1 o 0 en cada contador."""
    return ((r.region, str(r.fecha)),
            (int(r.es_critico), int(r.alerta_temperatura), int(r.alerta_suelo), int(r.alerta_bateria)))


def sumar(a, b):
    """REDUCE: suma posición por posición. Es asociativa y conmutativa, así que sirve de combiner."""
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3])


# Variante A: emitir un par por CADA medición válida (con ceros si no es crítica)
t = time.perf_counter()
pares_a = rdd.map(a_par)
res_a = pares_a.reduceByKey(sumar)
grupos_a = res_a.collect()
t_a = time.perf_counter() - t

# Variante B: filtrar antes del map, solo viajan las mediciones críticas
t = time.perf_counter()
pares_b = rdd.filter(lambda r: r.es_critico).map(a_par)
res_b = pares_b.reduceByKey(sumar)
grupos_b = res_b.collect()
t_b = time.perf_counter() - t

print(f"Variante A (emite ceros):     {pares_a.count():>7} pares en el map -> {len(grupos_a)} grupos  {t_a:.2f} s")
print(f"Variante B (filtra antes):    {pares_b.count():>7} pares en el map -> {len(grupos_b)} grupos  {t_b:.2f} s")
print("Si algún día-región no tuviera críticos, la variante B no lo mostraría (no emitió ningún par).")

# Validación contra el resultado del job batch (DataFrame) ya guardado en HDFS
rdd_df = res_a.map(lambda kv: (kv[0][0], kv[0][1]) + kv[1]) \
              .toDF(["region", "fecha", "eventos_criticos", "por_temperatura", "por_suelo", "por_bateria"])
ref = spark.read.parquet(REFERENCIA).withColumn("fecha", F.col("fecha").cast("string"))
cols = ["eventos_criticos", "por_temperatura", "por_suelo", "por_bateria"]
comp = rdd_df.alias("r").join(ref.alias("b"), ["region", "fecha"], "full_outer")
dif = comp.filter(" OR ".join(f"NOT (r.{c} <=> b.{c})" for c in cols))
print(f"Grupos RDD: {rdd_df.count()}  Grupos batch: {ref.count()}  Diferencias: {dif.count()}")
totales = rdd_df.agg(*[F.sum(c).alias(c) for c in cols]).first()
print("Totales RDD:", totales.asDict())

rdd_df.coalesce(1).write.mode("overwrite").parquet(SALIDA)
spark.stop()
