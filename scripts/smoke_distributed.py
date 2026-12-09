"""Prueba de humo: demuestra que Spark ejecuta en los Workers del clúster (no en modo local)
y que lee y escribe en HDFS. Uso:
    docker compose exec jupyter spark-submit /workspace/scripts/smoke_distributed.py
"""
import socket
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke-distributed").getOrCreate()
sc = spark.sparkContext
print(f"master = {sc.master}")
assert sc.master.startswith("spark://"), "Spark está en modo local: revise spark.master"

# 24 tareas repartidas entre los ejecutores; cada una informa en qué host corrió
por_host = (sc.parallelize(range(240_000), 24)
              .map(lambda _: (socket.gethostname(), 1))
              .reduceByKey(lambda a, b: a + b)
              .collect())
print("registros procesados por host del ejecutor:")
for host, n in sorted(por_host):
    print(f"  {host}: {n}")
print(f"ejecutores distintos: {len(por_host)}")

# Escritura y lectura en HDFS
ruta = "hdfs://namenode:8020/tmp/smoke"
spark.range(100_000).write.mode("overwrite").parquet(ruta)
print(f"filas leídas desde HDFS: {spark.read.parquet(ruta).count()}")
spark.stop()
