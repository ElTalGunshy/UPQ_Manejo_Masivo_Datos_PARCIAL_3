#!/usr/bin/env python3
"""
Actividad 3B: Spark — temperatura media por sensor con ventana deslizante.

  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_ventana.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, avg
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (
    SparkSession.builder
    .appName("Kafka-VentanaTemp")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", to_timestamp(col("timestamp")))
)

# Watermark 30s + ventana 30s slide 10s
con_wm = parsed.withWatermark("event_time", "30 seconds")

agg = (
    con_wm
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id"),
    )
    .agg(avg("temperatura").alias("temp_media"))
)

query = (
    agg.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)

print("Temp media por ventana/sensor. Ctrl+C para parar.")
query.awaitTermination()
