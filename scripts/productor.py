"""Productor continuo: publica mediciones IoT en Kafka con frecuencia configurable.

Uso (dentro del contenedor jupyter):
    python productor.py --tasa 10                 # 10 eventos por segundo, sin fin (Ctrl+C para parar)
    python productor.py --tasa 200 --duracion 120 # 200 ev/s durante 2 minutos
"""
import argparse
import json
import os
import signal
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
from kafka import KafkaProducer

from generador import PROTOCOLOS, REGIONES   # mismas regiones y protocolos que el histórico

ZONA = ZoneInfo("America/Bogota")   # hora local de los sensores (igual a spark.sql.session.timeZone)


def argumentos():
    p = argparse.ArgumentParser()
    p.add_argument("--tasa", type=float, default=10, help="eventos por segundo")
    p.add_argument("--duracion", type=int, default=0, help="segundos; 0 = sin fin")
    p.add_argument("--dispositivos", type=int, default=600)
    p.add_argument("--semilla", type=int, default=7)
    p.add_argument("--faltantes", type=float, default=0.01)
    p.add_argument("--invalidos", type=float, default=0.02)
    p.add_argument("--duplicados", type=float, default=0.02)
    p.add_argument("--tardios", type=float, default=0.02, help="eventos que llegan con retraso")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "iot-sensores"))
    return p.parse_args()


class Flota:
    """Los dispositivos de campo: cada uno con región, protocolo y batería propios."""

    def __init__(self, n, rng):
        self.rng = rng
        self.region = rng.choice(list(REGIONES), size=n)
        self.protocolo = rng.choice(PROTOCOLOS, size=n, p=[0.4, 0.25, 0.2, 0.15])
        self.bateria = rng.uniform(40, 100, size=n)
        self.contador = 0

    def medicion(self, ahora):
        rng, d = self.rng, int(self.rng.integers(len(self.region)))
        t_base, h_base = REGIONES[self.region[d]]
        ciclo = np.sin((ahora.hour - 9) / 24 * 2 * np.pi)
        sol = max(np.sin((ahora.hour - 6) / 12 * np.pi), 0)
        self.bateria[d] = max(self.bateria[d] - rng.uniform(0, 0.05), 0)   # se descarga poco a poco
        self.contador += 1
        return {
            "event_id": f"RT{int(ahora.timestamp())}-{self.contador:07d}",
            "device_id": f"DEV{d:04d}",
            "timestamp": ahora.strftime("%Y-%m-%d %H:%M:%S"),
            "region": str(self.region[d]),
            "temperature": round(t_base + 6 * ciclo + rng.normal(0, 2.5), 2),
            "humidity": round(float(np.clip(h_base - 10 * ciclo + rng.normal(0, 6), 5, 100)), 2),
            "soil_moisture": round(float(np.clip(rng.normal(45, 15), 0, 100)), 2),
            "battery_level": round(float(self.bateria[d]), 2),
            "protocol": str(self.protocolo[d]),
            "water_turbidity": round(float(min(rng.lognormal(np.log(8), 0.9), 1000)), 2),
            "solar_battery_level": round(float(np.clip(35 + 55 * sol + rng.normal(0, 8), 0, 100)), 2),
        }


def ensuciar(ev, a, rng, conteo):
    """Mismos tipos de error que el histórico, aplicados evento por evento."""
    if rng.random() < a.faltantes:
        campo = rng.choice([k for k in ev if k != "timestamp"])
        ev[campo] = None
        conteo["faltantes"] += 1
    if rng.random() < a.invalidos:
        campo, valor = [("temperature", 999.0), ("humidity", 140.0), ("soil_moisture", -12.0),
                        ("battery_level", 180.0), ("water_turbidity", 4000.0),
                        ("solar_battery_level", 150.0)][rng.integers(6)]
        ev[campo] = valor
        conteo["invalidos"] += 1
    if rng.random() < a.tardios:   # llega ahora pero ocurrió hasta 90 s antes
        t = datetime.strptime(ev["timestamp"], "%Y-%m-%d %H:%M:%S")
        ev["timestamp"] = (t - timedelta(seconds=int(rng.integers(10, 90)))).strftime("%Y-%m-%d %H:%M:%S")
        conteo["tardios"] += 1
    return ev


def main():
    a = argumentos()
    rng = np.random.default_rng(a.semilla)
    flota = Flota(a.dispositivos, rng)
    productor = KafkaProducer(
        bootstrap_servers=a.bootstrap,
        key_serializer=lambda k: k.encode() if k else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
        linger_ms=20,            # agrupa mensajes durante 20 ms antes de enviarlos
        acks=1,                  # el broker confirma cada lote
    )
    conteo = {"enviados": 0, "faltantes": 0, "invalidos": 0, "duplicados": 0, "tardios": 0}
    parar = {"ya": False}
    signal.signal(signal.SIGINT, lambda *_: parar.update(ya=True))   # Ctrl+C termina limpio
    signal.signal(signal.SIGTERM, lambda *_: parar.update(ya=True))

    inicio = ultimo_reporte = time.time()
    intervalo = 1.0 / a.tasa
    siguiente = inicio
    print(f"Publicando en {a.topic} ({a.bootstrap}) a {a.tasa} ev/s. Ctrl+C para parar.")
    while not parar["ya"] and (a.duracion == 0 or time.time() - inicio < a.duracion):
        ev = ensuciar(flota.medicion(datetime.now(ZONA)), a, rng, conteo)
        productor.send(a.topic, key=ev["device_id"], value=ev)   # la clave decide la partición
        conteo["enviados"] += 1
        if rng.random() < a.duplicados:                           # reenvío: mismo evento dos veces
            productor.send(a.topic, key=ev["device_id"], value=ev)
            conteo["duplicados"] += 1

        siguiente += intervalo                                    # marca el ritmo pedido
        espera = siguiente - time.time()
        if espera > 0:
            time.sleep(espera)
        if time.time() - ultimo_reporte >= 10:
            transcurrido = time.time() - inicio
            print(f"[{transcurrido:6.0f} s] enviados={conteo['enviados']} "
                  f"tasa real={conteo['enviados'] / transcurrido:.1f} ev/s")
            ultimo_reporte = time.time()

    productor.flush()
    productor.close()
    print("Resumen:", json.dumps(conteo))


if __name__ == "__main__":
    main()
