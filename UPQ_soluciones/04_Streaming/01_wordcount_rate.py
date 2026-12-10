#!/usr/bin/env python3
"""
Streaming 1 — WordCount con fuente 'rate' (demo automática, sin netcat).
Equivalente conceptual al Streaming1.ipynb del material.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, lit, when
import time

spark = (
    SparkSession.builder
    .appName("Streaming1-WordCount-Rate")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("STREAMING 1: WordCount (fuente rate — demo automática)")

# Fuente rate: genera filas con timestamp + value (contador)
# Simulamos "líneas de texto" a partir del valor numérico
rateDF = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 2)
    .load()
)

# Convertimos el número en "palabras" artificiales para el ejemplo
lineasDF = rateDF.select(
    when(col("value") % 3 == 0, lit("hola mundo spark"))
    .when(col("value") % 3 == 1, lit("hola spark streaming"))
    .otherwise(lit("mundo datos spark"))
    .alias("value")
)

palabrasDF = lineasDF.select(
    explode(split(col("value"), " ")).alias("palabra")
)
cantidadDF = palabrasDF.groupBy("palabra").count()

query = (
    cantidadDF.writeStream
    .format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)

print("Query iniciada. Mostrará el conteo acumulado cada ~5 s.")
print("Se detendrá automáticamente a los 25 segundos...\n")

time.sleep(25)
query.stop()
spark.stop()
print("\nDemo WordCount (rate) finalizada.")
