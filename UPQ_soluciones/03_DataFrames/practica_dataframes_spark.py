#!/usr/bin/env python3
"""
Práctica Completa: DataFrames en Spark (PySpark)
Solución de todos los ejercicios y el proyecto.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, avg, max as spark_max, min as spark_min, sum as spark_sum,
    count, desc, rank, year, month, upper, split, trim, concat, concat_ws,
    to_date, broadcast
)
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType
import time

# Crear SparkSession
spark = SparkSession.builder \
    .appName("Practica-DataFrames-Spark") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("PRÁCTICA COMPLETA: DATAFRAMES EN SPARK")

# CHECKPOINT 1
print("CHECKPOINT 1")

# 1. Crea un DataFrame con datos de empleados
data_emp = [("Ana", 25000, "Venta"), ("Luis", 32000, "IT")]
df_emp = spark.createDataFrame(data_emp, ["nombre", "salario", "departamento"])
print("\n1. DataFrame de empleados:")
df_emp.show()

# 2. Selecciona el nombre y crea una nueva columna salario_futuro aumentado un 10%
df_emp2 = df_emp.select(
    "nombre",
    (col("salario") * 1.10).alias("salario_futuro")
)
print("\n2. Nombre + salario_futuro (+10%):")
df_emp2.show()

# 3. Filtra solo los empleados de "Venta" que ganen menos de 30000
df_filtrado = df_emp.filter((col("departamento") == "Venta") & (col("salario") < 30000))
print("\n3. Empleados de Venta con salario < 30000:")
df_filtrado.show()

# CHECKPOINT 2
print("CHECKPOINT 2: Agregaciones")

# Usando el DataFrame anterior (añadimos más datos para que tenga sentido)
data_emp_full = [
    ("Ana", 25000, "Venta"),
    ("Luis", 32000, "IT"),
    ("Maria", 28000, "Venta"),
    ("Pedro", 45000, "IT"),
    ("Laura", 30000, "Marketing")
]
df_emp_full = spark.createDataFrame(data_emp_full, ["nombre", "salario", "departamento"])

print("\nDataFrame completo:")
df_emp_full.show()

res_agg = df_emp_full.groupBy("departamento").agg(
    avg("salario").alias("salario_medio"),
    count("*").alias("num_empleados")
)
print("\nSalario medio y número de empleados por departamento:")
res_agg.show()

# CHECKPOINT 3: Window Functions
print("CHECKPOINT 3: Window Functions")

print("""
Para clasificar empleados por salario DENTRO de cada departamento:
ventana = Window.partitionBy("departamento").orderBy(col("salario").desc())
""")

ventana = Window.partitionBy("departamento").orderBy(col("salario").desc())
df_rank = df_emp_full.withColumn("ranking_salario", rank().over(ventana))
print("Ranking por departamento:")
df_rank.orderBy("departamento", "ranking_salario").show()

# CHECKPOINT 4: Joins
print("CHECKPOINT 4: Joins")

print("""
Para ver TODOS los empleados, tengan o no proyecto asignado:
Usar LEFT JOIN (manteniendo todas las filas de la tabla izquierda = empleados)
""")

empleados = spark.createDataFrame([
    (1, "Ana"), (2, "Juan"), (3, "María")
], ["id", "nombre"])

proyectos = spark.createDataFrame([
    (2, "ProyectoX"), (3, "ProyectoY")
], ["id_empleado", "proyecto"])

print("LEFT JOIN:")
empleados.join(proyectos, empleados.id == proyectos.id_empleado, "left").show()

# EJERCICIO 1: Creación y Exploración
print("EJERCICIO 1: Creación y Exploración")

data1 = [
    ("Ana", 28, "Ventas", 35000),
    ("Juan", 35, "IT", 45000),
    ("María", 42, "IT", 55000),
    ("Pedro", 31, "Ventas", 38000),
    ("Laura", 29, "Marketing", 40000)
]
df1 = spark.createDataFrame(data1, ["nombre", "edad", "departamento", "salario"])

print("\n1. DataFrame creado:")
df1.show()

print("\n2. Esquema:")
df1.printSchema()

print("\nPrimeras 3 filas:")
df1.show(3)

print(f"\n3. Total de empleados: {df1.count()}")

# EJERCICIO 2: Filtrado
print("EJERCICIO 2: Filtrado")

print("\n1. Empleados de IT con salario > 40000:")
df1.filter((col("departamento") == "IT") & (col("salario") > 40000)).show()

print("\n2. Empleados de Ventas O Marketing:")
df1.filter((col("departamento") == "Ventas") | (col("departamento") == "Marketing")).show()

print("\n3. Empleados que NO sean de IT:")
df1.filter(~(col("departamento") == "IT")).show()

print("\n4. Empleados entre 30 y 40 años:")
df1.filter((col("edad") >= 30) & (col("edad") <= 40)).show()

# EJERCICIO 3: Manipulación de Columnas
print("EJERCICIO 3: Manipulación de Columnas")

df3 = df1.withColumn(
    "salario_en_5_años",
    col("salario") + (col("salario") * 0.05 * 5)
).withColumnRenamed("nombre", "empleado")

print("DataFrame con salario_en_5_años y nombre renombrado a empleado:")
df3.show()

# EJERCICIO 4: Agregaciones
print("EJERCICIO 4: Agregaciones")

print("\n1. Salario promedio por departamento:")
df1.groupBy("departamento").agg(avg("salario").alias("salario_promedio")).show()

print("\n2. Salario máximo y mínimo por departamento:")
df1.groupBy("departamento").agg(
    spark_max("salario").alias("salario_max"),
    spark_min("salario").alias("salario_min")
).show()

print("\n3. Empleados por departamento:")
df1.groupBy("departamento").count().show()

print("\n4. Gasto total en salarios por departamento (ordenado mayor a menor):")
df1.groupBy("departamento").agg(
    spark_sum("salario").alias("gasto_total")
).orderBy(desc("gasto_total")).show()

# EJERCICIO 5: Window Functions
print("EJERCICIO 5: Window Functions")

data_ventas = [
    ("Enero", "ProdA", 100),
    ("Enero", "ProdB", 150),
    ("Febrero", "ProdA", 120)
]
df_ventas = spark.createDataFrame(data_ventas, ["mes", "producto", "ventas"])

ventana_mes = Window.partitionBy("mes").orderBy(col("ventas").desc())
df_ranking = df_ventas.withColumn("ranking", rank().over(ventana_mes))

print("Ranking de productos por ventas para cada mes:")
df_ranking.orderBy("mes", "ranking").show()

# EJERCICIO 6: Joins
print("EJERCICIO 6: Joins")

df_personas = spark.createDataFrame([
    ("Ana", 1), ("Luis", 2), ("Marta", 3)
], ["Nombre", "DeptID"])

df_deptos = spark.createDataFrame([
    (1, "IT"), (2, "HR")
], ["DeptID", "NombreDep"])

print("LEFT JOIN (Personas LEFT JOIN Departamentos):")
resultado_join = df_personas.join(df_deptos, "DeptID", "left")
resultado_join.show()

print("¿Qué pasa con Marta?")
print("Marta tiene DeptID=3, que no existe en la tabla de departamentos.")
print("Por eso NombreDep aparece como null para Marta.")

# EJERCICIO 7: SQL Puro
print("EJERCICIO 7: SQL Puro")

df1.createOrReplaceTempView("empleados")

print("Filtro 'IT con salario > 40000' usando spark.sql():")
df_sql = spark.sql("""
    SELECT * FROM empleados
    WHERE departamento = 'IT' AND salario > 40000
""")
df_sql.show()

# EJERCICIO 8: Funciones de String
print("EJERCICIO 8: Funciones de String")

data_nombres = [
    (" Juan ", "García"),
    ("Ana", " Pérez ")
]
df_nombres = spark.createDataFrame(data_nombres, ["nombre", "apellido"])

df_limpio = df_nombres.withColumn("nombre", trim(col("nombre"))) \
                      .withColumn("apellido", trim(col("apellido"))) \
                      .withColumn("Nombre_Completo", concat_ws(" ", col("nombre"), col("apellido")))

print("Nombres limpios y Nombre_Completo:")
df_limpio.show()

# PROYECTO: Análisis de Ventas
print("PROYECTO: Análisis de Ventas")

# 1. Cargar el CSV
print("\n1. Cargando pdi_sales.csv ...")
df_sales = spark.read.csv(
    "DATOS/pdi_sales.csv",
    header=True,
    inferSchema=True,
    sep=";"
)

# El CSV trae espacios al final en Zip y Country ("France " vs "France"):
# se limpian para no partir los grupos
df_sales = df_sales.withColumn("Country", trim(col("Country"))) \
                   .withColumn("Zip", trim(col("Zip")))

# 2. Esquema y conteo
print("\n2. Esquema:")
df_sales.printSchema()
total_filas = df_sales.count()
print(f"\nTotal de filas: {total_filas}")

# 3. Total de ingresos (Revenue) por país, ordenado de mayor a menor
print("\n3. Total de ingresos (Revenue) por país (ordenado mayor a menor):")
df_revenue_country = df_sales.groupBy("Country").agg(
    spark_sum("Revenue").alias("total_revenue")
).orderBy(desc("total_revenue"))
df_revenue_country.show(20, truncate=False)

# 4. Filtrar ventas de Alemania con más de 1 unidad
print("\n4. Ventas de Alemania (Germany) con Units > 1:")
df_germany = df_sales.filter(
    (col("Country") == "Germany") & (col("Units") > 1)
)
print(f"Número de filas que cumplen: {df_germany.count()}")
df_germany.show(10, truncate=False)

# 5. Código postal (Zip) con mayor número de ventas (filas) en Alemania
print("\n5. Código postal (Zip) con mayor número de ventas en Alemania:")
df_zip_germany = df_sales.filter(col("Country") == "Germany") \
    .groupBy("Zip").count() \
    .orderBy(desc("count"))
df_zip_germany.show(5, truncate=False)

top_zip = df_zip_germany.first()
print(f"\n>>> El Zip con más ventas en Alemania es: {top_zip['Zip']} con {top_zip['count']} ventas")

# 6. Añadir columna de clasificación: Revenue > 500 → "Alta", sino "Normal"
print("\n6. Añadiendo columna 'Categoria' (Alta si Revenue > 500, Normal en caso contrario):")
df_cat = df_sales.withColumn(
    "Categoria",
    when(col("Revenue") > 500, "Alta").otherwise("Normal")
)
df_cat.select("ProductID", "Revenue", "Country", "Categoria").show(15, truncate=False)

print("\nDistribución de categorías:")
df_cat.groupBy("Categoria").count().show()

# 7. (Bonus) Media de ingresos (Revenue) por año
print("\n7. (Bonus) Media de ingresos (Revenue) por año:")
# Date viene como texto M/D/AAAA
df_year = df_sales.withColumn(
    "fecha",
    to_date(col("Date"), "M/d/yyyy")
).withColumn(
    "anio",
    year(col("fecha"))
)

df_media_anio = df_year.groupBy("anio").agg(
    avg("Revenue").alias("media_revenue"),
    count("*").alias("num_ventas")
).orderBy("anio")

df_media_anio.show(20, truncate=False)

print("PRÁCTICA COMPLETADA CON ÉXITO")

spark.stop()
