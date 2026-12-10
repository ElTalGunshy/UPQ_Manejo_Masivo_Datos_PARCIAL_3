#!/usr/bin/env python3
"""
Solución completa: 1_Spark_Standalone.pdf
Adaptado a entorno con 8 GB RAM (local[2], memoria limitada).
"""

from pyspark.sql import SparkSession
from pyspark import SparkContext
import os

# Configuración base (bajo consumo de memoria)
def crear_spark(app_name="SparkStandalone", executor_mem="512m", shuffle_parts=4):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.executor.memory", executor_mem)
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", str(shuffle_parts))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

print("1. SPARK STANDALONE - SOLUCIÓN COMPLETA")

# EJERCICIO 1: Configurar SparkSession Personalizada
print("EJERCICIO 1: SparkSession personalizada")

spark = crear_spark("MiPrimerAnalisis", executor_mem="1g", shuffle_parts=8)
sc = spark.sparkContext

print(f"App Name      : {spark.sparkContext.appName}")
print(f"Master        : {spark.sparkContext.master}")
print(f"Spark Version : {spark.version}")
print(f"Executor mem  : {spark.conf.get('spark.executor.memory')}")
print(f"Shuffle parts : {spark.conf.get('spark.sql.shuffle.partitions')}")
print("Sesión creada correctamente")

# EJERCICIO 2: Operaciones Básicas con RDDs
print("EJERCICIO 2: Operaciones básicas con RDDs")

numeros = list(range(1, 21))
rdd_nums = sc.parallelize(numeros)

print(f"Total de elementos : {rdd_nums.count()}")
print(f"Primeros 5         : {rdd_nums.take(5)}")
print(f"Suma               : {rdd_nums.sum()}")
print(f"Máximo             : {rdd_nums.max()}")
print(f"Mínimo             : {rdd_nums.min()}")

# EJERCICIO 3: Transformaciones map y filter
print("EJERCICIO 3: map y filter")

rdd_50 = sc.parallelize(range(1, 51))
multiplicados = rdd_50.map(lambda x: x * 3)
mayores_50 = multiplicados.filter(lambda x: x > 50)

print(f"Después de *3 (muestra) : {multiplicados.take(10)} ...")
print(f"Mayores a 50 (muestra)  : {mayores_50.take(10)} ...")
print(f"Total mayores a 50      : {mayores_50.count()}")  # esperado 34

# EJERCICIO 4: Pares Clave-Valor
print("EJERCICIO 4: Pares clave-valor")

ventas = [
    ("Laptop", 1200),
    ("Mouse", 25),
    ("Laptop", 1100),
    ("Teclado", 75),
    ("Mouse", 30),
    ("Laptop", 1300),
]
rdd_ventas = sc.parallelize(ventas)

total_por_producto = rdd_ventas.reduceByKey(lambda a, b: a + b)
conteo_ventas = rdd_ventas.mapValues(lambda v: 1).reduceByKey(lambda a, b: a + b)
producto_max = total_por_producto.reduce(lambda a, b: a if a[1] > b[1] else b)

print("Total por producto:")
for prod, total in sorted(total_por_producto.collect()):
    print(f"  {prod}: {total}")
print("Número de ventas:")
for prod, n in sorted(conteo_ventas.collect()):
    print(f"  {prod}: {n}")
print(f"Producto con mayor total: {producto_max[0]} ({producto_max[1]})")

# EJERCICIO 5: Lectura y Procesamiento de Archivo CSV (persons.csv)
print("EJERCICIO 5: Lectura de persons.csv")

# El archivo real tiene: name,age,gender,salary
path_persons = "file://" + os.path.abspath("./DATOS/persons.csv")
rdd_raw = sc.textFile(path_persons)
header = rdd_raw.first()
rdd_data = rdd_raw.filter(lambda line: line != header)

def parse_person(line):
    try:
        parts = line.split(",")
        name = parts[0]
        age = int(parts[1])
        return (name, age)
    except Exception:
        return None

personas = rdd_data.map(parse_person).filter(lambda x: x is not None)
mayores_30 = personas.filter(lambda x: x[1] > 30)

print(f"Encabezado        : {header}")
print(f"Total personas    : {personas.count()}")
print(f"Mayores de 30     : {mayores_30.count()}")
print("Mayores de 30:")
for nombre, edad in mayores_30.collect():
    print(f"  {nombre}: {edad} años")

# PROYECTO: Análisis de Stocks
print("PROYECTO: Análisis de Stocks")

# Reiniciamos con la config del proyecto
spark.stop()
spark = crear_spark("AnalisisStocks", executor_mem="512m", shuffle_parts=4)
sc = spark.sparkContext

# --- Paso 1: Carga ---
path_stocks = "file://" + os.path.abspath("./DATOS/stocks.txt")
rdd = sc.textFile(path_stocks)
print(f"\nPaso 1 - Primeras 5 líneas:")
for line in rdd.take(5):
    print(f"  {line}")

# --- Paso 2: Parseo ---
def parsear_linea(linea):
    try:
        partes = linea.strip().split(",")
        if len(partes) != 4:
            return None
        simbolo = partes[0]
        fecha = partes[1]
        precio = float(partes[2])
        volumen = int(partes[3])
        return (simbolo, fecha, precio, volumen)
    except Exception:
        return None

rdd_parseado = rdd.map(parsear_linea).filter(lambda x: x is not None)
print(f"\nPaso 2 - Líneas válidas: {rdd_parseado.count()}")

# --- Paso 3: Estadísticas por símbolo ---
simbolo_precio = rdd_parseado.map(lambda x: (x[0], x[2]))

precio_max = simbolo_precio.reduceByKey(lambda a, b: max(a, b))
precio_min = simbolo_precio.reduceByKey(lambda a, b: min(a, b))
precio_promedio = simbolo_precio.aggregateByKey(
    (0.0, 0),
    lambda acc, valor: (acc[0] + valor, acc[1] + 1),
    lambda a, b: (a[0] + b[0], a[1] + b[1]),
).mapValues(lambda x: x[0] / x[1])

print("\nPaso 3 - Precio máximo por símbolo:")
for s, p in sorted(precio_max.collect()):
    print(f"  {s}: ${p:.2f}")

print("\nPrecio promedio por símbolo:")
for s, p in sorted(precio_promedio.collect()):
    print(f"  {s}: ${p:.2f}")

# --- Paso 4: Volumen por fecha ---
fecha_volumen = rdd_parseado.map(lambda x: (x[1], x[3]))
volumen_por_fecha = fecha_volumen.reduceByKey(lambda a, b: a + b)
top_fechas = volumen_por_fecha.sortBy(lambda x: x[1], ascending=False)

print("\nPaso 4 - Top 10 días con mayor volumen:")
for fecha, vol in top_fechas.take(10):
    print(f"  {fecha}: {vol:,} acciones")

# --- Paso 5: Volatilidad ---
stats_por_simbolo = simbolo_precio.aggregateByKey(
    (float("-inf"), float("inf")),
    lambda acc, precio: (max(acc[0], precio), min(acc[1], precio)),
    lambda a, b: (max(a[0], b[0]), min(a[1], b[1])),
)
volatilidad = stats_por_simbolo.mapValues(
    lambda x: ((x[0] - x[1]) / x[1]) * 100 if x[1] != 0 else 0.0
)
mas_volatiles = volatilidad.sortBy(lambda x: x[1], ascending=False).take(5)
mas_estables = volatilidad.sortBy(lambda x: x[1], ascending=True).take(5)

print("\nPaso 5 - Símbolos más volátiles:")
for s, v in mas_volatiles:
    print(f"  {s}: {v:.2f}%")
print("Símbolos más estables:")
for s, v in mas_estables:
    print(f"  {s}: {v:.2f}%")

# --- Paso 6: Guardar resultados y resumen ---
os.makedirs("./RESULTADOS", exist_ok=True)

# Guardar (modo local simple: colectar y escribir, evita problemas de permisos de Hadoop)
with open("./RESULTADOS/volumen_por_fecha.txt", "w") as f:
    for fecha, vol in sorted(volumen_por_fecha.collect()):
        f.write(f"{fecha}\t{vol}\n")

with open("./RESULTADOS/stats_por_simbolo.txt", "w") as f:
    for s, (mx, mn) in sorted(stats_por_simbolo.collect()):
        f.write(f"{s}\tmax={mx:.2f}\tmin={mn:.2f}\n")

total_registros = rdd_parseado.count()
simbolos_unicos = rdd_parseado.map(lambda x: x[0]).distinct().count()
simbolo_mayor_precio = precio_promedio.sortBy(lambda x: x[1], ascending=False).first()
dia_mayor_volumen = volumen_por_fecha.sortBy(lambda x: x[1], ascending=False).first()
simbolo_mas_volatil = volatilidad.sortBy(lambda x: x[1], ascending=False).first()

print("RESUMEN EJECUTIVO - ANÁLISIS DE STOCKS")
print(f"Total de registros procesados     : {total_registros:,}")
print(f"Número de símbolos únicos         : {simbolos_unicos}")
print(f"Símbolo con mayor precio promedio : {simbolo_mayor_precio[0]} (${simbolo_mayor_precio[1]:.2f})")
print(f"Día con mayor volumen             : {dia_mayor_volumen[0]} ({dia_mayor_volumen[1]:,} acciones)")
print(f"Símbolo más volátil               : {simbolo_mas_volatil[0]} ({simbolo_mas_volatil[1]:.2f}%)")

spark.stop()
print("\nAnálisis completado. Sesión cerrada.")
print("Archivos generados en ./RESULTADOS/")
