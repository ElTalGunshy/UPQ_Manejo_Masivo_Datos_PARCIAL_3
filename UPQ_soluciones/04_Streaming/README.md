# 4. Streaming en Spark — Solución

## Scripts incluidos

| Script | Descripción |
|--------|-------------|
| `01_wordcount_rate.py` | WordCount con fuente `rate` (demo automática, no necesita netcat) |
| `02_wordcount_socket.py` | WordCount escuchando en `localhost:9999` (versión real del material) |
| `03_modos_salida.py` | Compara `complete` vs `update` vs `append` |
| `04_triggers.py` | Trigger con `processingTime="8 seconds"` |

## Cómo ejecutar en tu WSL (8 GB RAM)

```bash
cd ~/projects   # o donde hayas puesto los scripts
python 01_wordcount_rate.py
python 03_modos_salida.py
python 04_triggers.py
```

### WordCount con socket (2 terminales)

**Terminal 1:**
```bash
python 02_wordcount_socket.py
```

**Terminal 2:**
```bash
# Instalar netcat si no lo tienes
sudo apt install netcat-traditional

# Escuchar
nc -l -p 9999
```

Escribe frases y pulsa Enter. El conteo se actualiza en la Terminal 1.

## Conceptos cubiertos

- Structured Streaming (`readStream` / `writeStream`)
- Fuentes: `socket`, `rate`, ficheros
- Sinks: `console`, `memory`, ficheros
- Output modes: `complete`, `update`, `append`
- Triggers: `processingTime`, `once`, `availableNow`
- Transformaciones stateful vs stateless

## Nota de memoria

Todos los scripts usan `local[2]` + 512 MB executor + 1 GB driver, apto para tu laptop de 8 GB.
