"""Generador histórico de mediciones IoT agroindustriales con errores controlados.

Uso:
    python generador.py --registros 1000000 --semilla 42 --salida data/raw/historico.csv
"""
import argparse
import json
import numpy as np
import pandas as pd

REGIONES = {  # región: temperatura media (°C) y humedad relativa media (%)
    "Antioquia": (22, 75), "Valle del Cauca": (26, 70), "Meta": (28, 78),
    "Huila": (27, 65), "Tolima": (29, 62), "Córdoba": (30, 80),
}
PROTOCOLOS = ["LoRaWAN", "NB-IoT", "Zigbee", "Wi-Fi"]


def argumentos():
    p = argparse.ArgumentParser()
    p.add_argument("--registros", type=int, default=1_000_000)
    p.add_argument("--dispositivos", type=int, default=600)
    p.add_argument("--dias", type=int, default=30)
    p.add_argument("--inicio", default="2026-11-01")
    p.add_argument("--semilla", type=int, default=42)
    p.add_argument("--duplicados", type=float, default=0.02)   # 2 % de filas repetidas
    p.add_argument("--faltantes", type=float, default=0.01)    # 1 % con valores vacíos
    p.add_argument("--invalidos", type=float, default=0.02)    # 2 % fuera de rango
    p.add_argument("--salida", default="data/raw/historico.csv")
    return p.parse_args()


def mediciones_limpias(a, rng):
    """Paso 1: registros correctos y realistas."""
    n = a.registros
    nombres = list(REGIONES)
    # Cada dispositivo pertenece siempre a la misma región
    region_disp = rng.choice(nombres, size=a.dispositivos)
    disp = rng.integers(0, a.dispositivos, size=n)
    region = region_disp[disp]
    # Cada dispositivo usa siempre la misma tecnología de comunicación
    protocolo = rng.choice(PROTOCOLOS, size=a.dispositivos, p=[0.4, 0.25, 0.2, 0.15])[disp]

    # Instantes aleatorios dentro del periodo, ordenados en el tiempo
    segundos = np.sort(rng.integers(0, a.dias * 86_400, size=n))
    ts = pd.Timestamp(a.inicio) + pd.to_timedelta(segundos, unit="s")
    hora = ts.hour.to_numpy()

    base_t = np.array([REGIONES[r][0] for r in nombres])[pd.Categorical(region, nombres).codes]
    base_h = np.array([REGIONES[r][1] for r in nombres])[pd.Categorical(region, nombres).codes]
    ciclo = np.sin((hora - 9) / 24 * 2 * np.pi)          # más calor hacia las 15 h
    temperatura = base_t + 6 * ciclo + rng.normal(0, 2.5, n)
    humedad = np.clip(base_h - 10 * ciclo + rng.normal(0, 6, n), 5, 100)
    suelo = np.clip(rng.normal(45, 15, n), 0, 100)
    # La batería baja con el tiempo y cada dispositivo arranca con una carga distinta
    carga0 = rng.uniform(60, 100, a.dispositivos)
    bateria = np.clip(carga0[disp] - segundos / (a.dias * 86_400) * rng.uniform(20, 70, n), 0, 100)
    # Turbidez del agua de riego en NTU: casi siempre baja, con picos ocasionales (distribución log-normal)
    turbidez = np.clip(rng.lognormal(mean=np.log(8), sigma=0.9, size=n), 0, 1000)
    # Batería del panel solar: se carga con el sol (6 h a 18 h) y se descarga de noche
    sol = np.clip(np.sin((hora - 6) / 12 * np.pi), 0, None)
    solar = np.clip(35 + 55 * sol + rng.normal(0, 8, n), 0, 100)

    return pd.DataFrame({
        "event_id": [f"EV{i:09d}" for i in range(n)],
        "device_id": [f"DEV{d:04d}" for d in disp],
        "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "region": region,
        "temperature": temperatura.round(2),
        "humidity": humedad.round(2),
        "soil_moisture": suelo.round(2),
        "battery_level": bateria.round(2),
        "protocol": protocolo,
        "water_turbidity": turbidez.round(2),
        "solar_battery_level": solar.round(2),
    })


def ensuciar(df, a, rng):
    """Paso 2: inyecta faltantes, valores fuera de rango y duplicados. Devuelve df y conteos."""
    n = len(df)
    conteo = {}

    # Faltantes: se vacía UNA columna elegida al azar en cada fila afectada
    filas = rng.choice(n, int(n * a.faltantes), replace=False)
    columnas = rng.choice(["event_id", "device_id", "region", "temperature", "humidity",
                           "soil_moisture", "battery_level", "protocol", "water_turbidity",
                           "solar_battery_level"], size=len(filas))
    for col in np.unique(columnas):
        df.loc[filas[columnas == col], col] = None
        conteo[f"faltante_{col}"] = int((columnas == col).sum())

    # Fuera de rango: valores imposibles para un sensor ambiental
    filas = rng.choice(n, int(n * a.invalidos), replace=False)
    tipo = rng.integers(0, 6, size=len(filas))
    df.loc[filas[tipo == 0], "temperature"] = rng.choice([-99.0, 85.0, 999.0], (tipo == 0).sum())
    df.loc[filas[tipo == 1], "humidity"] = rng.uniform(101, 150, (tipo == 1).sum()).round(2)
    df.loc[filas[tipo == 2], "soil_moisture"] = rng.uniform(-30, -1, (tipo == 2).sum()).round(2)
    df.loc[filas[tipo == 3], "battery_level"] = rng.uniform(101, 200, (tipo == 3).sum()).round(2)
    df.loc[filas[tipo == 4], "water_turbidity"] = rng.choice([-5.0, 4000.0], (tipo == 4).sum())
    df.loc[filas[tipo == 5], "solar_battery_level"] = rng.uniform(101, 200, (tipo == 5).sum()).round(2)
    for k, col in enumerate(["temperature", "humidity", "soil_moisture", "battery_level",
                             "water_turbidity", "solar_battery_level"]):
        conteo[f"fuera_rango_{col}"] = int((tipo == k).sum())

    # Duplicados: copias exactas de filas existentes (mismo event_id), mezcladas en el archivo
    copias = df.iloc[rng.choice(n, int(n * a.duplicados), replace=False)]
    df = pd.concat([df, copias]).sample(frac=1, random_state=a.semilla).reset_index(drop=True)
    conteo["duplicados"] = len(copias)
    return df, conteo


def main():
    a = argumentos()
    rng = np.random.default_rng(a.semilla)   # misma semilla -> mismo archivo
    df, conteo = ensuciar(mediciones_limpias(a, rng), a, rng)
    df.to_csv(a.salida, index=False)
    conteo["total_filas"] = len(df)
    with open(a.salida.replace(".csv", "_resumen.json"), "w", encoding="utf-8") as f:
        json.dump(conteo, f, indent=2, ensure_ascii=False)
    print(json.dumps(conteo, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
