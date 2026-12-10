#!/usr/bin/env python3
"""
Actividad 3A: Spark Structured Streaming — conteo de alertas por sensor.

Ejecutar con el conector Kafka:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py
  # o en PySpark 4.x:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 spark_conteo.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (
    SparkSession.builder
    .appName("Kafka-ConteoAlertas")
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
)

conteo = parsed.groupBy("sensor_id").count()

query = (
    conteo.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)

print("Conteo de alertas por sensor (cada 5 s). Ctrl+C para parar.")
query.awaitTermination()
