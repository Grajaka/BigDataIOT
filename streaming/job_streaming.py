"""Job de streaming [4.5]: lee los eventos del topic de Kafka, aplica las mismas reglas de
calidad que el batch, genera alertas y calcula la temperatura promedio por región en
ventanas de 1 minuto con tiempo del evento. Todo se guarda en HDFS con checkpoints.

Uso (con el productor corriendo en otra terminal):
    docker compose exec jupyter spark-submit /workspace/streaming/job_streaming.py --consola
    docker compose exec jupyter spark-submit /workspace/streaming/job_streaming.py --temp-max 30 --ventana "2 minutes"
"""
import argparse
import os
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.quality import ESQUEMA_ENTRADA, UMBRALES, tipar, validar  # noqa: E402


def argumentos():
    p = argparse.ArgumentParser(description="Streaming de sensores IoT desde Kafka")
    p.add_argument("--temp-max", type=float, default=UMBRALES["temp_max"])
    p.add_argument("--suelo-min", type=float, default=UMBRALES["suelo_min"])
    p.add_argument("--bateria-min", type=float, default=UMBRALES["bateria_min"])
    p.add_argument("--ventana", default="1 minute", help="tamaño de la ventana de tiempo del evento")
    p.add_argument("--watermark", default="2 minutes", help="cuánto retraso se tolera en un evento")
    p.add_argument("--trigger", default="10 seconds", help="cada cuánto se lanza un microbatch")
    p.add_argument("--duracion", type=int, default=0, help="segundos antes de detenerse (0 = sin fin)")
    p.add_argument("--consola", action="store_true", help="además, imprime las alertas en la terminal")
    p.add_argument("--base", default="/datos/results/streaming")
    p.add_argument("--checkpoints", default="/checkpoints")
    return p.parse_args()


def leer_kafka(spark: SparkSession) -> DataFrame:
    """Fuente: el topic de Kafka. El valor llega en bytes; se convierte a texto y se interpreta el JSON."""
    crudo = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
             .option("subscribe", os.environ.get("KAFKA_TOPIC", "iot-sensores"))
             .option("startingOffsets", "earliest")   # solo la primera vez; después manda el checkpoint
             .load())
    return (crudo.select(F.from_json(F.col("value").cast("string"), ESQUEMA_ENTRADA).alias("e"),
                         F.col("partition"), F.col("offset"))
                 .select("e.*", "partition", "offset"))


def main():
    a = argumentos()
    umbrales = {"temp_max": a.temp_max, "suelo_min": a.suelo_min, "bateria_min": a.bateria_min}
    spark = SparkSession.builder.appName("gdm-streaming").getOrCreate()

    eventos = (validar(tipar(leer_kafka(spark)), umbrales)
               .withColumn("region", F.coalesce("region", F.lit("SIN_REGION")))
               .withWatermark("timestamp", a.watermark))

    # Duplicados (reenvíos del productor): se descartan si llegan dentro del watermark.
    # Un evento sin event_id usa como clave su posición en Kafka (partición-offset), que es única:
    # así no se fusionan todos los nulos en uno, y la fuente se lee una sola vez (sin union).
    eventos = (eventos
               .withColumn("clave", F.coalesce("event_id", F.concat_ws("-", "partition", "offset")))
               .dropDuplicatesWithinWatermark(["clave"]))

    # 1. Alertas: cada medición válida que supera un umbral, con el tipo de alerta
    alertas = (eventos.filter("es_critico")
               .withColumn("tipo", F.concat_ws(",",
                           F.when(F.col("alerta_temperatura"), F.lit("temperatura")),
                           F.when(F.col("alerta_suelo"), F.lit("suelo")),
                           F.when(F.col("alerta_bateria"), F.lit("bateria"))))
               .select("timestamp", "region", "device_id", "tipo", "temperature",
                       "soil_moisture", "battery_level", "event_id", "partition", "offset"))

    # 2. Temperatura promedio por región en ventanas de tiempo del evento
    ventanas = (eventos.filter("es_valido")
                .groupBy(F.window("timestamp", a.ventana), "region")
                .agg(F.round(F.avg("temperature"), 2).alias("temp_promedio"),
                     F.count("*").alias("mediciones"),
                     F.sum(F.col("es_critico").cast("int")).alias("criticos"))
                .select(F.col("window.start").alias("inicio"), F.col("window.end").alias("fin"),
                        "region", "temp_promedio", "mediciones", "criticos"))

    # Sinks en HDFS: Parquet en modo append, cada uno con su propio checkpoint
    def a_parquet(df, nombre):
        return (df.writeStream.format("parquet").outputMode("append")
                .option("path", f"{a.base}/{nombre}")
                .option("checkpointLocation", f"{a.checkpoints}/{nombre}")
                .trigger(processingTime=a.trigger).queryName(nombre).start())

    consultas = [a_parquet(alertas, "alertas"), a_parquet(ventanas, "ventanas")]
    if a.consola:
        consultas.append(alertas.writeStream.format("console").outputMode("append")
                         .option("truncate", False).option("numRows", 15)
                         .trigger(processingTime=a.trigger).queryName("consola").start())

    # Progreso de cada microbatch (evidencia de procesamiento continuo)
    inicio, vistos = time.time(), {}
    try:
        while any(q.isActive for q in consultas):
            for q in consultas:
                p = q.lastProgress
                if p and vistos.get(q.name) != p["batchId"]:
                    vistos[q.name] = p["batchId"]
                    print(f"[{q.name}] batch={p['batchId']} filas={p['numInputRows']} "
                          f"entrada={p.get('inputRowsPerSecond', 0):.1f}/s "
                          f"proceso={p.get('processedRowsPerSecond', 0):.1f}/s "
                          f"duración={p['durationMs'].get('triggerExecution', 0)} ms "
                          f"watermark={p.get('eventTime', {}).get('watermark', '-')}", flush=True)
            if a.duracion and time.time() - inicio > a.duracion:
                break
            time.sleep(2)
    except KeyboardInterrupt:
        pass
    for q in consultas:
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
