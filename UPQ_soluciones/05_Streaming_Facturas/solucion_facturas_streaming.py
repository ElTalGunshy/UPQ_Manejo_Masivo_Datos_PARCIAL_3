#!/usr/bin/env python3
"""
Streaming Facturas — Versión STREAMING

Monitorea la carpeta ENTRADA/ continuamente.
Cuando aparecen nuevos JSON, los procesa (explode + flatten)
y escribe en SALIDA/ en modo append.

Para simular llegada de archivos:
  cp DATOS_TMP/Invoice-set2.json ENTRADA/
  cp DATOS_TMP/Invoice-set3.json ENTRADA/

Configurado con:
  - outputMode("append")   ← correcto: solo filas nuevas, sin agregación stateful
  - checkpointLocation
  - trigger(processingTime="1 minute")  (como pide el material)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, ArrayType, LongType
)
import os
import time
import shutil

spark = (
    SparkSession.builder
    .appName("Facturas-Streaming")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("FACTURAS — VERSIÓN STREAMING")

invoice_schema = StructType([
    StructField("InvoiceNumber", StringType(), True),
    StructField("CreatedTime", LongType(), True),
    StructField("StoreID", StringType(), True),
    StructField("PosID", StringType(), True),
    StructField("CashierID", StringType(), True),
    StructField("CustomerType", StringType(), True),
    StructField("CustomerCardNo", StringType(), True),
    StructField("TotalAmount", DoubleType(), True),
    StructField("NumberOfItems", IntegerType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("TaxableAmount", DoubleType(), True),
    StructField("CGST", DoubleType(), True),
    StructField("SGST", DoubleType(), True),
    StructField("CESS", DoubleType(), True),
    StructField("DeliveryType", StringType(), True),
    StructField("InvoiceLineItems", ArrayType(StructType([
        StructField("ItemCode", StringType(), True),
        StructField("ItemDescription", StringType(), True),
        StructField("ItemPrice", DoubleType(), True),
        StructField("ItemQty", IntegerType(), True),
        StructField("TotalValue", DoubleType(), True),
    ])), True),
])

entrada_path = os.path.abspath("./ENTRADA")
salida_path = os.path.abspath("./SALIDA")
checkpoint_path = os.path.abspath("./chk-point-dir")

# CORREGIDO: ya no se borran el checkpoint ni la salida al arrancar.
# Antes el script los eliminaba siempre, asi que nunca se podia reanudar
# desde el checkpoint. Ahora se conservan: si quieres una demo limpia,
# borra a mano las carpetas chk-point-dir y SALIDA antes de correrlo.
# (Se crean solo si no existen.)
os.makedirs(checkpoint_path, exist_ok=True)
os.makedirs(salida_path, exist_ok=True)

# --- READ STREAM ---
raw_df = (
    spark.readStream
    .schema(invoice_schema)
    .option("maxFilesPerTrigger", 1)   # 1 archivo por micro-batch (demo)
    .json("file://" + entrada_path)
)

# --- TRANSFORMACIÓN (idéntica al batch) ---
explode_df = raw_df.selectExpr(
    "InvoiceNumber", "CreatedTime", "StoreID",
    "PosID", "CustomerType", "PaymentMethod", "DeliveryType",
    "explode(InvoiceLineItems) as LineItem"
)

limpio_df = (
    explode_df
    .withColumn("ItemCode", expr("LineItem.ItemCode"))
    .withColumn("ItemDescription", expr("LineItem.ItemDescription"))
    .withColumn("ItemPrice", expr("LineItem.ItemPrice"))
    .withColumn("ItemQty", expr("LineItem.ItemQty"))
    .withColumn("TotalValue", expr("LineItem.TotalValue"))
    .drop("LineItem")
)

# --- WRITE STREAM ---
# outputMode = "append"  →  tiene sentido: solo filas nuevas, sin agregación
query = (
    limpio_df.writeStream
    .format("json")
    .outputMode("append")
    .option("path", "file://" + salida_path)
    .option("checkpointLocation", "file://" + checkpoint_path)
    .queryName("FacturasWriter")
    .trigger(processingTime="1 minute")
    .start()
)

print(f"Monitoreando: {entrada_path}")
print(f"Escribiendo en: {salida_path}")
print(f"Checkpoint:     {checkpoint_path}")
print("Trigger: cada 1 minuto")
print("\nSimulando llegada de archivos desde DATOS_TMP en 75 s y 135 s...")
print("(También puedes copiar manualmente archivos a ENTRADA/)\n")

# Simular llegada de nuevos archivos
def copiar_despues(segundos, origen, destino_nombre):
    time.sleep(segundos)
    src = os.path.join("./DATOS_TMP", origen)
    dst = os.path.join("./ENTRADA", destino_nombre)
    if os.path.exists(src):
        shutil.copy(src, dst)
        print(f"→ [{segundos}s] Copiado {origen} → ENTRADA/")

import threading
t1 = threading.Thread(target=copiar_despues, args=(75, "Invoice-set2.json", "Invoice-set2.json"))
t2 = threading.Thread(target=copiar_despues, args=(135, "Invoice-set3.json", "Invoice-set3.json"))
t1.start()
t2.start()

# Dejar correr ~200 s: 3 micro-batches de 1 min (set1, set2, set3)
time.sleep(200)
query.stop()
t1.join()
t2.join()

# Contar resultados
print("RESULTADOS EN SALIDA/")
resultado = spark.read.json("file://" + salida_path)
print(f"Total líneas de artículo escritas: {resultado.count()}")
resultado.select(
    "InvoiceNumber", "StoreID", "ItemCode", "ItemDescription", "ItemQty", "TotalValue"
).show(10, truncate=False)

spark.stop()
print("\nStreaming de facturas finalizado.")
