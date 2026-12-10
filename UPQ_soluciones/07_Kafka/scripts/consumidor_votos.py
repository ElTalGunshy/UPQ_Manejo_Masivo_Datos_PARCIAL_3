#!/usr/bin/env python3
"""Práctica guiada: consumidor de votos (Consumer Group)."""
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "votos-eurovision",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-escrutinio",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)

print("Centro de Escrutinio iniciado. Esperando votos...")
for mensaje in consumer:
    v = mensaje.value
    print(
        f"Recibido Voto #{v['id_voto']} en [Partición {mensaje.partition}] "
        f"- Key: {mensaje.key} → {v['candidato']}"
    )
