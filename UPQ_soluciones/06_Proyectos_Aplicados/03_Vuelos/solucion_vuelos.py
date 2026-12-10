#!/usr/bin/env python3
"""
Proyecto 3: Vuelos y Retrasos
Joins, agregaciones, when/otherwise, Window Functions, SQL
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, avg, count, sum as spark_sum, desc, rank,
    substring, expr
)
from pyspark.sql.window import Window
import os

spark = (
    SparkSession.builder
    .appName("VuelosRetrasos")
    .master("local[2]")
    .config("spark.executor.memory", "1g")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("PROYECTO 3: Vuelos y Retrasos")

# 1. Carga y exploración
print("\n--- 1. Carga ---")

delays = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("./DATOS/departure_delays.csv")
)

airports = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("sep", "\t")
    .option("lineSep", "\r")          # formato Mac clásico
    .csv("./DATOS/airport-codes-na.tsv")
)

print("Esquema delays:")
delays.printSchema()
print(f"Filas delays: {delays.count():,}")

print("\nEsquema airports:")
airports.printSchema()
print(f"Filas airports: {airports.count():,}")
airports.show(5, truncate=False)

# 2. Join: añadir ciudad y estado de origen
print("\n--- 2. Join origin ↔ IATA ---")

vuelos = (
    delays.join(
        airports.select(
            col("IATA").alias("origin"),
            col("City").alias("origin_city"),
            col("State").alias("origin_state"),
        ),
        on="origin",
        how="left",
    )
)

print(f"Filas tras join: {vuelos.count():,}")
vuelos.select("date", "delay", "origin", "origin_city", "origin_state", "destination").show(5, truncate=False)

# 3. Categorizar retraso
print("\n--- 3. Categoría de retraso ---")

vuelos = vuelos.withColumn(
    "delay_category",
    when(col("delay") <= 0, "A tiempo")
    .when(col("delay") <= 15, "Leve")
    .when(col("delay") <= 60, "Moderado")
    .otherwise("Severo"),
)

print("Distribución de categorías:")
vuelos.groupBy("delay_category").count().orderBy(desc("count")).show()

# 4. Agregaciones por estado
print("\n--- 4. Retraso medio y % Severo por estado ---")

por_estado = (
    vuelos.groupBy("origin_state")
    .agg(
        avg("delay").alias("delay_medio"),
        count("*").alias("total_vuelos"),
        spark_sum(when(col("delay_category") == "Severo", 1).otherwise(0)).alias("severos"),
    )
    .withColumn("pct_severo", (col("severos") / col("total_vuelos") * 100))
    .orderBy(desc("delay_medio"))
)

por_estado.show(20, truncate=False)

# 5. Window: top 5 destinos con mayor retraso medio por origen
print("\n--- 5. Ranking destinos por aeropuerto de origen (top 5) ---")

retraso_ruta = (
    vuelos.groupBy("origin", "destination")
    .agg(avg("delay").alias("delay_medio"), count("*").alias("n_vuelos"))
)

w = Window.partitionBy("origin").orderBy(desc("delay_medio"))
ranked = (
    retraso_ruta
    .withColumn("ranking", rank().over(w))
    .filter(col("ranking") <= 5)
)

# Muestra ejemplo para unos cuantos orígenes
ranked.filter(col("origin").isin("ABE", "ATL", "JFK", "SFO", "ORD")).orderBy("origin", "ranking").show(30, truncate=False)

# 6. SQL: ruta con más vuelos
print("\n--- 6. SQL: ruta con más vuelos ---")

vuelos.createOrReplaceTempView("vuelos")

ruta_top = spark.sql("""
    SELECT origin, destination, COUNT(*) AS n_vuelos
    FROM vuelos
    GROUP BY origin, destination
    ORDER BY n_vuelos DESC
    LIMIT 5
""")
ruta_top.show(truncate=False)

# Bonus: hora del día
print("\n--- Bonus: retraso medio por franja horaria ---")

# date = MMDDHHmm  →  caracteres 5-6 = hora (0-index: [4:6])
vuelos_hora = vuelos.withColumn("hora", substring(col("date").cast("string"), 5, 2).cast("int"))

por_hora = (
    vuelos_hora.groupBy("hora")
    .agg(avg("delay").alias("delay_medio"), count("*").alias("n"))
    .orderBy("hora")
)
por_hora.show(24, truncate=False)

# Guardar resultados clave
os.makedirs("./RESULTADOS", exist_ok=True)
# CORREGIDO: toPandas().to_csv() falla en Python 3.12 (falta el modulo
# distutils). Se guarda con la API nativa de Spark. Ojo: write.csv crea
# una CARPETA con ese nombre y dentro un part-00000-*.csv (un solo
# archivo gracias a coalesce(1)); el contenido es el mismo CSV.
por_estado.coalesce(1).write.mode("overwrite").option("header", "true").csv("./RESULTADOS/retraso_por_estado.csv")
ruta_top.coalesce(1).write.mode("overwrite").option("header", "true").csv("./RESULTADOS/rutas_mas_frecuentes.csv")
print("→ Resultados en RESULTADOS/")

spark.stop()
print("\nProyecto 3 (Vuelos) completado.")
