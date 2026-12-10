#!/usr/bin/env python3
"""Actividad 1: Productor IoT — sensores de temperatura."""
from kafka import KafkaProducer
import json, random, time
from datetime import datetime, timezone

SENSORS = ["S-01", "S-02", "S-03", "S-04", "S-05"]

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor IoT iniciado → topic 'telemetria-bruta'")
for i in range(60):
    msg = {
        "sensor_id": random.choice(SENSORS),
        "temperatura": round(random.uniform(15.0, 45.0), 2),
        "humedad": round(random.uniform(30.0, 90.0), 1),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    producer.send("telemetria-bruta", value=msg)
    print(f"  [{i+1:02d}] {msg['sensor_id']} temp={msg['temperatura']}°C")
    time.sleep(0.5)

producer.flush()
print("60 mensajes enviados.")
