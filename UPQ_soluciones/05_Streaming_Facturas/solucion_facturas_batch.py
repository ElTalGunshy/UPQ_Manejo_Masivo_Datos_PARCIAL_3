#!/usr/bin/env python3
"""
Streaming Facturas — Versión BATCH (sin streaming)
Lee JSON de ENTRADA/, explode de InvoiceLineItems, escribe en SALIDA_BATCH/
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, ArrayType, LongType
)
import os

spark = (
    SparkSession.builder
    .appName("Facturas-Batch")
    .master("local[2]")
    .config("spark.executor.memory", "512m")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("FACTURAS — VERSIÓN BATCH")

# Esquema explícito (recomendado en el material)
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

entrada = "file://" + os.path.abspath("./ENTRADA")
raw_df = spark.read.schema(invoice_schema).json(entrada)

print("\n1. Esquema de entrada:")
raw_df.printSchema()
print(f"Facturas leídas: {raw_df.count()}")
raw_df.select("InvoiceNumber", "StoreID", "CustomerType", "PaymentMethod", "NumberOfItems").show(5, truncate=False)

# Explode
explode_df = raw_df.selectExpr(
    "InvoiceNumber", "CreatedTime", "StoreID",
    "PosID", "CustomerType", "PaymentMethod", "DeliveryType",
    "explode(InvoiceLineItems) as LineItem"
)

print("\n2. Tras explode:")
explode_df.printSchema()
explode_df.show(5, truncate=False)

# Aplanar
limpio_df = (
    explode_df
    .withColumn("ItemCode", expr("LineItem.ItemCode"))
    .withColumn("ItemDescription", expr("LineItem.ItemDescription"))
    .withColumn("ItemPrice", expr("LineItem.ItemPrice"))
    .withColumn("ItemQty", expr("LineItem.ItemQty"))
    .withColumn("TotalValue", expr("LineItem.TotalValue"))
    .drop("LineItem")
)

print("\n3. DataFrame limpio (plano):")
limpio_df.printSchema()
limpio_df.show(8, truncate=False)
print(f"Total líneas de artículo: {limpio_df.count()}")

# Guardar
salida = "./SALIDA_BATCH"
limpio_df.write.mode("overwrite").json(salida)
print(f"\nResultado guardado en {salida}/")

spark.stop()
