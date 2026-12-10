#!/usr/bin/env python3
"""Actividad 1: Consumidor IoT → MongoDB (colección telemetria)."""
from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    "telemetria-bruta",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

mongo = MongoClient("mongodb://localhost:27017/")
col = mongo["iot"]["telemetria"]

print("Consumidor IoT → MongoDB. Esperando mensajes...")
n = 0
for mensaje in consumer:
    doc = mensaje.value
    col.insert_one(doc)
    n += 1
    print(f"  Guardado #{n}: {doc['sensor_id']} {doc['temperatura']}°C")
    if n >= 30:  # demo: para tras 30 docs
        break

print(f"{n} documentos en MongoDB iot.telemetria")
print(f"   Total en colección: {col.count_documents({})}")
