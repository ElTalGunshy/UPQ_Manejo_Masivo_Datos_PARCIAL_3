#!/usr/bin/env python3
"""
Streaming 1 (versión socket) — WordCount escuchando en localhost:9999

CÓMO PROBARLO EN TU WSL (2 terminales):

  Terminal 1 (WSL):
    python 02_wordcount_socket.py

  Terminal 2 (WSL):
    nc -l -p 9999
    # (o: nc -lk 9999   si tienes ncat con keep-open)

  Luego escribe frases en la Terminal 2 y pulsa Enter:
    hola mundo
    hola spark
    mundo spark streaming

  Verás el conteo actualizado en la Terminal 1.
  Ctrl+C en Terminal 1 para parar.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col

spark = (
    SparkSession.builder
    .appName("Streaming1-WordCount-Socket")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("STREAMING 1: WordCount desde SOCKET (localhost:9999)")
print("Esperando datos en el puerto 9999...")
print("En otra terminal ejecuta:  nc -l -p 9999")
print("Escribe frases y pulsa Enter. Ctrl+C para salir.\n")

lineasDF = (
    spark.readStream
    .format("socket")
    .option("host", "localhost")
    .option("port", 9999)
    .load()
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
    .start()
)

query.awaitTermination()
