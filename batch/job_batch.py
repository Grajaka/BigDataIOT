"""Job batch [4.4]: lee el histórico crudo de HDFS, aplica las reglas de calidad,
guarda los datos limpios y rechazados en Parquet y calcula los indicadores.

Uso (desde la raíz del repo):
    docker compose exec jupyter spark-submit /workspace/batch/job_batch.py
    docker compose exec jupyter spark-submit /workspace/batch/job_batch.py --entrada /datos/raw/historico_5000000.csv
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # para importar common/ desde la raíz
from common.quality import ESQUEMA_ENTRADA, deduplicar, tipar, validar  # noqa: E402

COLUMNAS = ["event_id", "device_id", "timestamp", "region", "temperature", "humidity",
            "soil_moisture", "battery_level", "protocol", "water_turbidity", "solar_battery_level"]


def guardar(df: DataFrame, ruta: str, archivos: int = 1) -> None:
    """Escribe un resultado pequeño en Parquet, reemplazando la versión anterior."""
    df.coalesce(archivos).write.mode("overwrite").parquet(ruta)


def main() -> None:
    p = argparse.ArgumentParser(description="Job batch del histórico IoT")
    p.add_argument("--entrada", default="/datos/raw/historico.csv")
    p.add_argument("--base", default="/datos", help="carpeta HDFS donde se escriben las zonas")
    a = p.parse_args()

    spark = SparkSession.builder.appName("gdm-batch").getOrCreate()
    inicio = time.time()

    # 1. Lectura con esquema explícito (todo como texto; sin inferSchema, que obligaría a leer dos veces)
    crudo = spark.read.csv(a.entrada, header=True, schema=ESQUEMA_ENTRADA)

    # 2. Preparación: deduplicar, convertir tipos y validar con las reglas compartidas
    datos = (validar(tipar(deduplicar(crudo)))
             .withColumn("fecha", F.to_date("timestamp"))
             .withColumn("region", F.coalesce("region", F.lit("SIN_REGION"))))
    datos.cache()   # se reutiliza en todas las salidas: se calcula una sola vez

    validos = datos.filter("es_valido")
    invalidos = datos.filter(~F.col("es_valido"))

    # 3. Persistencia de las zonas: válidos particionados por fecha, rechazados con su motivo
    (validos.select(*COLUMNAS, "alerta_temperatura", "alerta_suelo", "alerta_bateria", "es_critico", "fecha")
            .repartition("fecha")                      # un archivo por día en vez de 12 por día
            .write.mode("overwrite").partitionBy("fecha").parquet(f"{a.base}/processed/sensores"))
    guardar(invalidos.select(*COLUMNAS, "motivos"), f"{a.base}/rejected/sensores")

    # 4. Indicadores
    res = f"{a.base}/results/batch"
    guardar(validos.groupBy("region", "fecha").agg(
                F.round(F.avg("temperature"), 2).alias("temp_promedio"),
                F.max("temperature").alias("temp_maxima"),
                F.min("temperature").alias("temp_minima"),
                F.round(F.avg("humidity"), 2).alias("humedad_promedio"),
                F.count("*").alias("mediciones")),
            f"{res}/clima_region_dia")
    guardar(validos.groupBy("device_id").agg(F.count("*").alias("mediciones_validas")),
            f"{res}/validas_por_dispositivo")
    guardar(invalidos.groupBy("region").agg(F.count("*").alias("mediciones_invalidas")),
            f"{res}/invalidas_por_region")
    guardar(validos.groupBy("region", "fecha").agg(
                F.sum(F.col("es_critico").cast("int")).alias("eventos_criticos"),
                F.sum(F.col("alerta_temperatura").cast("int")).alias("por_temperatura"),
                F.sum(F.col("alerta_suelo").cast("int")).alias("por_suelo"),
                F.sum(F.col("alerta_bateria").cast("int")).alias("por_bateria")),
            f"{res}/criticos_region_dia")
    # Registros afectados por cada regla: una fila inválida puede fallar varias reglas a la vez
    guardar(invalidos.select(F.explode(F.split("motivos", ";")).alias("regla"))
                     .groupBy("regla").agg(F.count("*").alias("registros")),
            f"{res}/afectados_por_regla")

    # 5. Resumen de la ejecución (también sirve para los experimentos)
    resumen = {
        "entrada": a.entrada,
        "leidos": crudo.count(),
        "tras_deduplicar": datos.count(),
        "validos": validos.count(),
        "invalidos": invalidos.count(),
        "criticos": validos.filter("es_critico").count(),
        "ejecutores": len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1,
    }
    resumen["segundos"] = round(time.time() - inicio, 1)
    print(json.dumps(resumen, ensure_ascii=False, indent=2))
    spark.createDataFrame([resumen]).coalesce(1).write.mode("overwrite").json(f"{res}/resumen_ejecucion")
    spark.stop()


if __name__ == "__main__":
    main()
