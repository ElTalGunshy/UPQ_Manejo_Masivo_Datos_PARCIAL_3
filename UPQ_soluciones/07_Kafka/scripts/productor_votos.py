#!/usr/bin/env python3
"""Práctica guiada: productor de votos Eurovisión (con Key = id_usuario)."""
from kafka import KafkaProducer
import json, random, time, uuid

CANDIDATOS = ["Cantante A", "Cantante B", "Cantante C", "Cantante D"]
USUARIOS = [f"usuario-{i}" for i in range(1, 21)]

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("App móvil de votos iniciada. Enviando...")
for i in range(1, 51):
    usuario = random.choice(USUARIOS)
    voto = {
        "id_voto": i,
        "candidato": random.choice(CANDIDATOS),
        "timestamp": time.time(),
    }
    producer.send("votos-eurovision", key=usuario, value=voto)
    print(f"  Voto #{i} | key={usuario} → {voto['candidato']}")
    time.sleep(0.3)

producer.flush()
print("50 votos enviados.")
