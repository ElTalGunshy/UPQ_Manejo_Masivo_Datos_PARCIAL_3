#!/usr/bin/env python3
"""Actividad 2: Filtra temperatura > 30°C y reenvía a alertas-criticas."""
from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    "telemetria-bruta",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-filtro",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Filtro de alertas (temp > 30°C) → topic alertas-criticas")
try:
    for mensaje in consumer:
        data = mensaje.value
        temp = data.get("temperatura", 0)
        if temp > 30:
            producer.send("alertas-criticas", value=data)
            print(f"  ALERTA → {data['sensor_id']} {temp}°C")
        else:
            print(f"  ok     → {data['sensor_id']} {temp}°C")
except KeyboardInterrupt:
    print("\nDeteniendo filtro...")
finally:
    # CORREGIDO: sin flush()/close() los mensajes que quedan en el buffer
    # del productor se pierden al cortar con Ctrl+C.
    producer.flush()
    producer.close()
    consumer.close()
    print("Productor y consumidor cerrados (sin mensajes perdidos).")
