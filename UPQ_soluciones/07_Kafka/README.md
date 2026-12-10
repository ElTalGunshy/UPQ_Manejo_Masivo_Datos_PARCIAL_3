# 07 · Apache Kafka — Solución completa

## Requisitos en tu WSL

```bash
# Python
pip install kafka-python pymongo

# Docker Desktop + WSL2 (ya lo tienes)
cd docker && docker compose up -d
```

Crear topics:

```bash
docker exec -it kafka-broker-1 kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic votos-eurovision --partitions 3 --replication-factor 1

docker exec -it kafka-broker-1 kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic telemetria-bruta --partitions 1 --replication-factor 1

docker exec -it kafka-broker-1 kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic alertas-criticas --partitions 1 --replication-factor 1
```

---

## Práctica guiada: Votos Eurovisión (Consumer Groups)

```bash
# Terminal 1, 2, 3 (consumidores del mismo group)
python scripts/consumidor_votos.py

# Terminal 4
python scripts/productor_votos.py
```

Observa el reparto por particiones y que la misma `key` (usuario) cae siempre en la misma partición.

---

## Actividad 1: IoT → MongoDB

```bash
# Terminal 1
python scripts/consumidor_iot.py

# Terminal 2
python scripts/productor_iot.py
```

Verifica en MongoDB: `mongosh` → `use iot` → `db.telemetria.find().limit(10)`

---

## Actividad 2: Pipeline de filtrado

```bash
# Terminal 1
python scripts/filtro_alertas.py

# Terminal 2
python scripts/consumidor_mongodb.py

# Terminal 3
python scripts/productor_sensor.py
```

MongoDB `iot.alertas_temperatura` solo debe tener `temperatura > 30`.

---

## Actividad 3: Spark Structured Streaming

Con el pipeline de la Actividad 2 generando datos en `alertas-criticas`:

```bash
# Conteo por sensor
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
  scripts/spark_conteo.py

# Ventana deslizante
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
  scripts/spark_ventana.py
```

(Ajusta la versión del conector `_2.12:3.5.0` o `_2.13:4.0.0` según tu Spark.)

---

## Entrega

- Scripts en este directorio + README
- Capturas: MongoDB con ≥10 docs, alertas solo >30°C, consola Spark
- Repo GitHub + PDF a Classroom
