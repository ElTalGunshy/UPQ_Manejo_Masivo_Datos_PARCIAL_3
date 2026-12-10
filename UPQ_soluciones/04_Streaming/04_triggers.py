#!/usr/bin/env python3
"""
Ejercicio: Triggers

Modifica el WordCount para que el trigger se dispare cada N segundos.
Observa que, aunque lleguen datos antes, el resultado solo se muestra
cuando se cumple el intervalo del trigger.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, lit, when
import time

spark = (
    SparkSession.builder
    .appName("Streaming-Triggers")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("TRIGGER: processingTime = '8 seconds'")
print("Aunque llegan 2 filas/segundo, el resultado se imprime ~cada 8 s")

rateDF = spark.readStream.format("rate").option("rowsPerSecond", 2).load()
lineas = rateDF.select(
    when(col("value") % 3 == 0, lit("alpha beta"))
    .when(col("value") % 3 == 1, lit("beta gamma"))
    .otherwise(lit("alpha gamma"))
    .alias("value")
)
palabras = lineas.select(explode(split(col("value"), " ")).alias("palabra"))
conteo = palabras.groupBy("palabra").count()

query = (
    conteo.writeStream
    .format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .trigger(processingTime="8 seconds")   # ← el ejercicio pide esto
    .start()
)

print("Query con trigger de 8 s. Observa los timestamps de cada batch...")
print("Se detendrá a los ~30 segundos.\n")

time.sleep(30)
query.stop()
spark.stop()
print("\nDemo de Triggers finalizada.")
print("""
Notas sobre triggers:
  - Sin trigger          → micro-batch tan pronto como hay datos
  - processingTime='1 minute' → espera a que pase el intervalo
  - once / availableNow  → procesa lo disponible y termina (batch-like)
  - continuous           → latencia de milisegundos (experimental)
""")
