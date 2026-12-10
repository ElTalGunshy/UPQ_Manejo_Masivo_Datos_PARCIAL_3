# Checkpoint: Tolerancia a fallos

**Pregunta:**  
Si tu `writeStream` usa como fuente un socket (`nc`) y el proceso se cae a mitad de un micro-batch, ¿puedes reiniciarlo y garantizar *exactly-once*? ¿Por qué sí o por qué no?

---

**Respuesta:**

**No**, no se puede garantizar *exactly-once* si la fuente es un socket.

**Razones:**

1. **La fuente no es replayable.**  
   Uno de los requisitos para *exactly-once* en Structured Streaming es que la fuente permita **volver a leer** los datos incompletos del micro-batch que falló. Un socket TCP (`nc`) entrega los datos una sola vez: si el proceso se cae, esos bytes ya se consumieron y no están disponibles de nuevo.

2. **No hay offsets ni posición de lectura recuperable.**  
   A diferencia de Kafka (offsets) o de ficheros (nombres + offsets en el checkpoint), el socket no tiene un cursor que Spark pueda guardar en `checkpointLocation` y usar al reiniciar.

3. **Consecuencia:**  
   - Al reiniciar, o bien se pierden los datos que estaban en vuelo (at-most-once),  
   - o, si se reenvían desde el productor, pueden generarse duplicados (at-least-once).  
   En ningún caso se obtiene *exactly-once*.

**Conclusión:**  
Para *exactly-once* hay que usar fuentes con soporte de replay (Kafka, ficheros, etc.), lógica determinista, checkpoint confiable y un sink idempotente. El socket solo es válido para demos y pruebas.
