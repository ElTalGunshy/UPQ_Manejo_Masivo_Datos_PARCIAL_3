#!/usr/bin/env python3
"""Actividad 2: Productor de telemetría bruta (mismo formato que productor_iot)."""
from kafka import KafkaProducer
import json, random, time
from datetime import datetime, timezone

SENSORS = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("productor_sensor → telemetria-bruta (continuo, Ctrl+C para parar)")
i = 0
try:
    while True:
        i += 1
        msg = {
            "sensor_id": random.choice(SENSORS),
            "temperatura": round(random.uniform(18.0, 42.0), 2),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        producer.send("telemetria-bruta", value=msg)
        print(f"  [{i}] {msg['sensor_id']} {msg['temperatura']}°C")
        time.sleep(1)
except KeyboardInterrupt:
    producer.flush()
    print("\nDetenido.")
