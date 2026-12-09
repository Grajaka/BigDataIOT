"""Muestra cuántos dispositivos distintos y cuántos mensajes hay en cada partición del topic."""
from collections import defaultdict
from kafka import KafkaConsumer

consumidor = KafkaConsumer("iot-sensores", bootstrap_servers="kafka:9092",
                           auto_offset_reset="earliest", consumer_timeout_ms=5000)
dispositivos, mensajes = defaultdict(set), defaultdict(int)
for m in consumidor:                       # recorre el topic desde el principio
    if m.key:
        dispositivos[m.partition].add(m.key.decode())
    mensajes[m.partition] += 1
for p in sorted(mensajes):
    print(f"P{p}: {len(dispositivos[p])} dispositivos, {mensajes[p]} mensajes")
