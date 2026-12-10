#!/usr/bin/env python3
"""
Solución completa: 2_RDD.pdf
8 Ejercicios + Proyecto Análisis de Calificaciones
Adaptado a 8 GB RAM (local[2], memoria limitada).
"""

from pyspark.sql import SparkSession
from pyspark import StorageLevel
import os

def crear_spark(app_name="RDD-Practica"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.executor.memory", "512m")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

spark = crear_spark()
sc = spark.sparkContext

print("2. RDD - SOLUCIÓN COMPLETA")

# EJERCICIO 1: Word Count Básico
print("EJERCICIO 1: Word Count Básico")

texto = ["hola mundo", "hola spark", "mundo spark"]
rdd = sc.parallelize(texto)
word_count = (
    rdd.flatMap(lambda line: line.split(" "))
       .map(lambda word: (word, 1))
       .reduceByKey(lambda a, b: a + b)
)
print("Conteo de palabras:")
for palabra, conteo in sorted(word_count.collect()):
    print(f"  {palabra}: {conteo}")

# EJERCICIO 2: Análisis de Ventas
print("EJERCICIO 2: Análisis de Ventas")

ventas = [("Madrid", 100), ("Barcelona", 200), ("Madrid", 50)]
rdd_v = sc.parallelize(ventas)

suma_ciudad = rdd_v.reduceByKey(lambda a, b: a + b)
mayores_100 = suma_ciudad.filter(lambda x: x[1] > 100)
ordenadas = mayores_100.sortBy(lambda x: x[1], ascending=False)

print("Suma por ciudad:")
for c, t in suma_ciudad.collect():
    print(f"  {c}: {t}")
print("Ciudades con ventas > 100 (ordenadas):")
for c, t in ordenadas.collect():
    print(f"  {c}: {t}")

# EJERCICIO 3: Filtrado y Transformación
print("EJERCICIO 3: Filtrado y Transformación (USD → EUR)")

precios_usd = sc.parallelize([10, 25, 40, 5, 100, 15])
resultado = precios_usd.filter(lambda x: x >= 20).map(lambda x: round(x * 0.9, 2))
print(f"Precios ≥ 20 USD convertidos a EUR: {resultado.collect()}")

# EJERCICIO 4: Procesamiento de CSV (productos)
print("EJERCICIO 4: Procesamiento de listas de productos")

lineas = sc.parallelize([
    "Leche,Huevos,Pan",
    "Manzanas,Peras",
    "Leche,Chocolate"
])
productos = lineas.flatMap(lambda l: l.split(","))
unicos = productos.distinct()
conteo = productos.map(lambda p: (p, 1)).reduceByKey(lambda a, b: a + b)

print(f"Productos únicos: {sorted(unicos.collect())}")
print("Conteo por producto:")
for p, c in sorted(conteo.collect()):
    print(f"  {p}: {c}")

# EJERCICIO 5: Análisis de Logs
print("EJERCICIO 5: Análisis de Logs")

# Crear archivo simulado
os.makedirs("./DATOS", exist_ok=True)
log_content = """ip,hora,metodo,url
192.168.1.1,10:00,GET,/index
192.168.1.2,10:01,POST,/login
192.168.1.1,10:02,GET,/imagen.jpg
192.168.1.3,10:03,GET,/home
192.168.1.1,10:04,GET,/about
192.168.1.2,10:05,GET,/dashboard"""
# CORREGIDO: antes se escribia sobre ./DATOS/access.log y se perdia
# el log original. El simulado va a un archivo aparte.
with open("./DATOS/access_simulado.log", "w") as f:
    f.write(log_content)

rdd_log = sc.textFile("file://" + os.path.abspath("./DATOS/access_simulado.log"))
header = rdd_log.first()
rdd_data = rdd_log.filter(lambda l: l != header)

peticiones_ip = (
    rdd_data.map(lambda l: (l.split(",")[0], 1))
            .reduceByKey(lambda a, b: a + b)
)
ips_activas = peticiones_ip.filter(lambda x: x[1] > 1)

print("Peticiones por IP:")
for ip, n in sorted(peticiones_ip.collect()):
    print(f"  {ip}: {n}")
print("IPs con más de 1 petición:")
for ip, n in sorted(ips_activas.collect()):
    print(f"  {ip}: {n}")

# Guardar resultado
os.makedirs("./RESULTADOS", exist_ok=True)
with open("./RESULTADOS/ips_activas.txt", "w") as f:
    for ip, n in sorted(ips_activas.collect()):
        f.write(f"{ip}\t{n}\n")
print("→ Resultado guardado en RESULTADOS/ips_activas.txt")

# EJERCICIO 6: Pipeline y Shuffle
print("EJERCICIO 6: Pipeline y Shuffle")

ventas6 = [
    ("Madrid", 100), ("Barcelona", 200),
    ("Madrid", 50), ("Valencia", 50)
]
rdd6 = sc.parallelize(ventas6)

resultado6 = (
    rdd6.filter(lambda x: x[1] >= 60)          # filtra < 60 (se quedan >= 60)
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda x: x[1], ascending=False)
)
print("Pipeline (filter ≥60 → reduceByKey → sortBy desc):")
for ciudad, total in resultado6.collect():
    print(f"  {ciudad}: {total}")

# EJERCICIO 7: Diferencia Map vs FlatMap
print("EJERCICIO 7: Map vs FlatMap")

frases = sc.parallelize(["Hola mundo", "Apache Spark es guay"])

con_map = frases.map(lambda s: s.split(" "))
con_flatmap = frases.flatMap(lambda s: s.split(" "))

print(f"map(split)    → collect(): {con_map.collect()}")
print(f"               (lista de listas)")
print(f"flatMap(split)→ collect(): {con_flatmap.collect()}")
print(f"               (lista plana de palabras)")

# EJERCICIO 8: Optimización
print("EJERCICIO 8: Optimización")

print("""
Si un RDD se usa 5 veces en diferentes cálculos, se debe:

  rdd.cache()   o   rdd.persist(StorageLevel.MEMORY_AND_DISK)

Razones:
- Evita recalcular el linaje (DAG) completo en cada acción.
- La primera acción materializa el RDD; las siguientes reutilizan la caché.
- Al terminar: rdd.unpersist()

Ejemplo práctico:
""")

rdd_demo = sc.parallelize(range(1, 1001))
rdd_demo.cache()

# Varias acciones reutilizando el mismo RDD cacheado
print(f"  count()  = {rdd_demo.count()}")
print(f"  sum()    = {rdd_demo.sum()}")
print(f"  max()    = {rdd_demo.max()}")
print(f"  filter>500 count = {rdd_demo.filter(lambda x: x > 500).count()}")

rdd_demo.unpersist()
print("  → RDD liberado de caché (unpersist)")

# PROYECTO: Análisis de Calificaciones
print("PROYECTO PRÁCTICO: Análisis de Calificaciones")

def cargar_notas(ruta, asignatura):
    """Carga un archivo nombre,nota → (nombre, asignatura, nota)"""
    rdd = sc.textFile("file://" + os.path.abspath(ruta))
    def parse(line):
        try:
            nombre, nota = line.strip().split(",")
            return (nombre.strip(), asignatura, float(nota))
        except Exception:
            return None
    return rdd.map(parse).filter(lambda x: x is not None)

mates  = cargar_notas("./DATOS/notas_mates.txt",  "Mates")
fisica = cargar_notas("./DATOS/notas_fisica.txt", "Fisica")
ingles = cargar_notas("./DATOS/notas_ingles.txt", "Ingles")

# Unificar (union)
todas = mates.union(fisica).union(ingles)
print(f"\nTotal de registros de notas: {todas.count()}")

# Alumnos por asignatura
print("\nAlumnos por asignatura:")
for asg in ["Mates", "Fisica", "Ingles"]:
    n = todas.filter(lambda x: x[1] == asg).map(lambda x: x[0]).distinct().count()
    print(f"  {asg}: {n} alumnos")

# --- Promedio por alumno ---
# (nombre, nota) → reduceByKey (suma, cont) → promedio
pares = todas.map(lambda x: (x[0], (x[2], 1)))  # (nombre, (nota, 1))
promedios = (
    pares.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
         .mapValues(lambda x: round(x[0] / x[1], 2))
)

print("\nPromedio por alumno (ordenado alfabéticamente):")
for nombre, prom in sorted(promedios.collect()):
    print(f"  {nombre:15s}: {prom:.2f}")

# --- Estadísticas globales ---
todas_notas = todas.map(lambda x: x[2])
print(f"\nEstadísticas globales:")
print(f"  Nota media global : {todas_notas.mean():.2f}")
print(f"  Nota máxima       : {todas_notas.max()}")
print(f"  Nota mínima       : {todas_notas.min()}")

# --- Operaciones de conjuntos: alumnos en todas las asignaturas ---
alumnos_mates  = mates.map(lambda x: x[0]).distinct()
alumnos_fisica = fisica.map(lambda x: x[0]).distinct()
alumnos_ingles = ingles.map(lambda x: x[0]).distinct()

en_todas = alumnos_mates.intersection(alumnos_fisica).intersection(alumnos_ingles)
solo_mates = alumnos_mates.subtract(alumnos_fisica.union(alumnos_ingles))

print(f"\nAlumnos presentes en las 3 asignaturas ({en_todas.count()}):")
for a in sorted(en_todas.collect()):
    print(f"  - {a}")

print(f"\nAlumnos solo en Mates ({solo_mates.count()}):")
for a in sorted(solo_mates.collect()):
    print(f"  - {a}")

# --- Mejor y peor alumno (por promedio) ---
# CORREGIDO: habia empate en el mejor promedio (Isabel y Rosa, 7.67) y
# .sortBy().first() devolvia una u otra sin control. Se desempata por
# nombre (promedio desc, nombre asc) -> siempre Isabel.
mejor = promedios.sortBy(lambda x: (-x[1], x[0])).first()
peor  = promedios.sortBy(lambda x: x[1], ascending=True).first()
print(f"\nMejor promedio  : {mejor[0]} ({mejor[1]})")
print(f"Peor promedio   : {peor[0]} ({peor[1]})")

# --- Guardar resultados ---
with open("./RESULTADOS/promedios_alumnos.txt", "w") as f:
    for nombre, prom in sorted(promedios.collect()):
        f.write(f"{nombre},{prom}\n")

with open("./RESULTADOS/alumnos_tres_asignaturas.txt", "w") as f:
    for a in sorted(en_todas.collect()):
        f.write(a + "\n")

print("\n→ Resultados guardados en RESULTADOS/")

# Pregunta de reflexión
print("PREGUNTA DE REFLEXIÓN: ¿Cuándo usar RDD vs DataFrame?")
print("""
Usaría un RDD cuando los datos no tienen un esquema fijo o cuando necesito
transformaciones de muy bajo nivel que SQL/Catalyst no expresan bien.

Ejemplo concreto: procesar logs de servidor en texto libre (líneas con formatos
irregulares, campos opcionales, mensajes de error variables). Con RDDs puedo
hacer un parseo línea a línea con lógica Python arbitraria (regex, estados,
excepciones) sin forzar un esquema rígido. En cuanto los datos ya están limpios
y tabulares (CSV, JSON, Parquet), paso a DataFrames para aprovechar Catalyst,
Tungsten y la sintaxis SQL/DataFrame API.
""")

spark.stop()
print("\nPráctica 2_RDD completada. Sesión cerrada.")
