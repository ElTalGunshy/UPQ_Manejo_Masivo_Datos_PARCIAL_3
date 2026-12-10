#!/usr/bin/env python3
"""Actividad 2: Guarda solo alertas-criticas en MongoDB."""
from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongo-alertas",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

mongo = MongoClient("mongodb://localhost:27017/")
col = mongo["iot"]["alertas_temperatura"]

print("Consumidor alertas → MongoDB iot.alertas_temperatura")
n = 0
for mensaje in consumer:
    doc = mensaje.value
    col.insert_one(doc)
    n += 1
    print(f"  #{n} {doc['sensor_id']} {doc['temperatura']}°C")
    if n >= 20:
        break

print(f"{n} alertas guardadas. Total en colección: {col.count_documents({})}")
# Verificación: todos deben tener temp > 30
bajo = col.count_documents({"temperatura": {"$lte": 30}})
print(f"   Documentos con temp ≤ 30 (debe ser 0): {bajo}")
