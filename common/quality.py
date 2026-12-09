"""Reglas de calidad compartidas por el flujo batch y el flujo streaming.

Todo se expresa con funciones de Spark SQL (sin UDF de Python), así que las reglas
se ejecutan dentro de la JVM de cada ejecutor y valen igual para un DataFrame
leído de HDFS (batch) o de Kafka (streaming).
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Esquema de entrada: todo llega como texto y se convierte de forma controlada,
# para que un valor mal escrito se marque como inválido en vez de romper la lectura.
ESQUEMA_ENTRADA = StructType([StructField(c, StringType()) for c in [
    "event_id", "device_id", "timestamp", "region", "temperature", "humidity",
    "soil_moisture", "battery_level", "protocol", "water_turbidity", "solar_battery_level",
]])

# Rangos admisibles (mínimo, máximo), ambos inclusive
RANGOS = {
    "temperature": (-10.0, 60.0),          # °C: fuera de esto es falla del sensor, no clima
    "humidity": (0.0, 100.0),              # %
    "soil_moisture": (0.0, 100.0),         # %
    "battery_level": (0.0, 100.0),         # %
    "water_turbidity": (0.0, 1000.0),      # NTU: rango de un turbidímetro de campo
    "solar_battery_level": (0.0, 100.0),   # %
}
OBLIGATORIOS = ["event_id", "device_id", "timestamp", "region", "protocol"]
PROTOCOLOS = ["LoRaWAN", "NB-IoT", "Zigbee", "Wi-Fi"]

# Umbrales de eventos críticos (parámetros del examen)
UMBRALES = {"temp_max": 35.0, "suelo_min": 20.0, "bateria_min": 15.0}


def tipar(df: DataFrame) -> DataFrame:
    """Convierte las columnas de texto a sus tipos. Lo que no se puede convertir queda en null."""
    for c in RANGOS:
        df = df.withColumn(c, F.col(c).cast(DoubleType()))
    return df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))


def _motivos() -> Column:
    """Lista de todos los problemas de la fila, separados por ';' (cadena vacía si no hay ninguno)."""
    reglas = [F.when(F.col(c).isNull(), F.lit(f"{c}_faltante")) for c in OBLIGATORIOS]
    for c, (lo, hi) in RANGOS.items():
        reglas.append(F.when(F.col(c).isNull(), F.lit(f"{c}_faltante")))
        reglas.append(F.when(~F.col(c).between(lo, hi), F.lit(f"{c}_fuera_rango")))
    reglas.append(F.when(F.col("protocol").isNotNull() & ~F.col("protocol").isin(PROTOCOLOS),
                         F.lit("protocol_desconocido")))
    return F.concat_ws(";", *reglas)   # concat_ws ignora los null: solo quedan las reglas que fallan


def validar(df: DataFrame, u: dict = UMBRALES) -> DataFrame:
    """Agrega: motivos, es_valido, las tres alertas y es_critico."""
    df = df.withColumn("motivos", _motivos()).withColumn("es_valido", F.col("motivos") == "")
    valida = F.col("es_valido")
    return (df
            .withColumn("alerta_temperatura", valida & (F.col("temperature") > u["temp_max"]))
            .withColumn("alerta_suelo", valida & (F.col("soil_moisture") < u["suelo_min"]))
            .withColumn("alerta_bateria", valida & (F.col("battery_level") < u["bateria_min"]))
            .withColumn("es_critico", F.col("alerta_temperatura") | F.col("alerta_suelo")
                        | F.col("alerta_bateria")))


def deduplicar(df: DataFrame) -> DataFrame:
    """Batch: deja una sola fila por event_id. Las filas sin event_id no se pueden comparar,
    así que se conservan para que la validación las marque como inválidas."""
    con_id = df.filter(F.col("event_id").isNotNull()).dropDuplicates(["event_id"])
    return con_id.unionByName(df.filter(F.col("event_id").isNull()))
