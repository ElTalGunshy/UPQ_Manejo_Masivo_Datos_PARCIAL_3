#!/usr/bin/env python3
"""
Ejercicio: Comparar modos de salida (complete vs update)

- complete → muestra TODA la tabla de agregación en cada batch
- update   → muestra solo las filas que cambiaron en ese batch
- append   → NO funciona con agregaciones sin watermark (lanza AnalysisException)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, lit, when
import time

spark = (
    SparkSession.builder
    .appName("Streaming-ModosSalida")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

def crear_stream():
    rateDF = spark.readStream.format("rate").option("rowsPerSecond", 1).load()
    lineas = rateDF.select(
        when(col("value") % 2 == 0, lit("hola mundo"))
        .otherwise(lit("hola spark"))
        .alias("value")
    )
    palabras = lineas.select(explode(split(col("value"), " ")).alias("palabra"))
    return palabras.groupBy("palabra").count()

print("MODO COMPLETE (tabla completa cada batch)")

df = crear_stream()
q1 = (
    df.writeStream
    .format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .trigger(processingTime="4 seconds")
    .queryName("complete_mode")
    .start()
)
time.sleep(14)
q1.stop()

print("MODO UPDATE (solo filas que cambiaron)")

df2 = crear_stream()
q2 = (
    df2.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", "false")
    .trigger(processingTime="4 seconds")
    .queryName("update_mode")
    .start()
)
time.sleep(14)
q2.stop()

print("MODO APPEND con agregación (debe fallar)")
try:
    df3 = crear_stream()
    q3 = (
        df3.writeStream
        .format("console")
        .outputMode("append")
        .start()
    )
    time.sleep(5)
    q3.stop()
except Exception as e:
    print(f"Esperado: {type(e).__name__}")
    print(f"   {str(e)[:200]}...")
    print("\n→ Append no está soportado en agregaciones sin watermark.")

spark.stop()
print("\nComparación de modos finalizada.")
print("""
Resumen:
  complete → sobrescribe y muestra todo el estado
  update   → solo filas nuevas o modificadas
  append   → solo inserciones; incompatible con agregaciones sin watermark
""")
