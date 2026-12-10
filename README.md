# Manejo Masivo de Datos — Parcial 3 (UPQ)

Repositorio con las prácticas y soluciones de **Manejo Masivo de Datos** (Universidad Politécnica de Querétaro), incluyendo únicamente el proyecto `03_Vuelos` dentro de `06_Proyectos_Aplicados`.

## Estructura del repositorio

- `UPQ_soluciones/01_Spark_Standalone/` — Práctica en modo standalone (`solucion_01_spark_standalone.py`, `DATOS/` y `RESULTADOS/`).
- `UPQ_soluciones/02_RDD/` — Operaciones con RDDs (`solucion_02_rdd.py`, `DATOS/` y `RESULTADOS/`).
- `UPQ_soluciones/03_DataFrames/` — Práctica con DataFrames y Spark (`practica_dataframes_spark.py`, `Practica_DataFrames_Spark_Solucion.pdf` y `DATOS/`).
- `UPQ_soluciones/04_Streaming/` — Ejercicios de Structured Streaming (`01_wordcount_rate.py`, `02_wordcount_socket.py`, `03_modos_salida.py`, `04_triggers.py`, `README.md` y carpetas de datos/resultados).
- `UPQ_soluciones/05_Streaming_Facturas/` — Procesamiento batch y streaming de facturas (`solucion_facturas_batch.py`, `solucion_facturas_streaming.py`, `checkpoint_tolerancia_fallos.md`, `ENTRADA/` y `DATOS_TMP/`).
- `UPQ_soluciones/06_Proyectos_Aplicados/03_Vuelos/` — Proyecto aplicado de vuelos (`solucion_vuelos.py`, `DATOS/` y `RESULTADOS/`).
- `UPQ_soluciones/07_Kafka/` — Integración con Apache Kafka, Docker y Spark (`docker/docker-compose.yml`, `README.md` y scripts en `scripts/`).
- `requirements.txt` — Dependencias de Python necesarias para ejecutar los scripts.

## Requisitos previos

- **Python 3.10+** y `pip`
- **Java (JDK 11 o 17)** configurado en `JAVA_HOME` (requerido por `pyspark`)
- **Docker y Docker Compose** (opcional, para levantar servicios en `UPQ_soluciones/07_Kafka/docker/docker-compose.yml`)

## Instalación y ejecución para pruebas

1. Clonar el repositorio y entrar a la carpeta:

```bash
git clone git@github.com:ElTalGunshy/UPQ_Manejo_Masivo_Datos_PARCIAL_3.git
cd UPQ_Manejo_Masivo_Datos_PARCIAL_3
