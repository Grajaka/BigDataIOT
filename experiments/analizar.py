"""Análisis de los experimentos [fase 6]: tiempos, speedup, eficiencia, recursos y carga del streaming.
Lee results/experimentos/*.csv y deja tablas (.csv/.md) y gráficas (.png) en la misma carpeta.
Uso:  python3 experiments/analizar.py   (desde la raíz del repo o dentro del contenedor jupyter)"""
import re
from pathlib import Path

import matplotlib
matplotlib.use("Agg")                      # sin pantalla: solo guarda PNG
import matplotlib.pyplot as plt
import pandas as pd

DIR = Path(__file__).resolve().parent.parent / "results" / "experimentos"


# 1. Tiempos por escenario ---------------------------------------------------------------
def tiempos():
    c = pd.read_csv(DIR / "corridas.csv")
    t = (c.groupby("escenario")
          .agg(workers=("workers", "first"), registros=("registros", "first"),
               corridas=("segundos", "size"), mediana_s=("segundos", "median"),
               min_s=("segundos", "min"), max_s=("segundos", "max"))
          .reset_index())
    t["registros_por_s"] = (t["registros"] / t["mediana_s"]).round(0)
    return c, t


def metricas(t):
    m = t.set_index("escenario")["mediana_s"]
    speedup = m["A"] / m["B"]              # mismo volumen, 1 vs 2 workers
    return {
        "speedup_A_B": round(speedup, 2),
        "eficiencia_2w": round(speedup / 2, 2),     # 1.0 = escalamiento perfecto
        "factor_tiempo_C_B": round(m["C"] / m["B"], 2),  # 5x datos con 2 workers; < 5 = mejor que lineal
    }


# 2. Recursos (docker stats) -------------------------------------------------------------
UNIDADES = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}

def a_mib(texto):                          # "448.5MiB / 2.5GiB" -> 448.5
    valor, unidad = re.match(r"([\d.]+)\s*([A-Za-z]+)", texto.split("/")[0].strip()).groups()
    return float(valor) * UNIDADES[unidad]

def recursos():
    s = pd.read_csv(DIR / "docker_stats.csv")
    s["cpu"] = s["cpu_pct"].astype(str).str.rstrip("%").astype(float)
    s["mem_mib"] = s["memoria"].map(a_mib)
    s["rol"] = s["contenedor"].str.extract(r"(spark-worker-\d|jupyter|datanode\d|namenode)")[0]
    return (s.groupby(["escenario", "rol"])
             .agg(cpu_prom_pct=("cpu", "mean"), cpu_max_pct=("cpu", "max"), mem_max_mib=("mem_mib", "max"))
             .round(1).reset_index())


# 3. Carga del streaming -----------------------------------------------------------------
LINEA = re.compile(r"\[(alertas|ventanas)\] batch=(\d+) filas=(\d+) entrada=([\d.]+)/s proceso=([\d.]+)/s duración=(\d+) ms")

def streaming():
    # se lee el log completo del job: la barra de progreso de Spark puede ir en la misma línea
    log, niv = DIR / "logs" / "streaming_carga.log", DIR / "streaming_niveles.csv"
    if not (log.exists() and niv.exists()):
        return None
    filas = [m.groups() for m in LINEA.finditer(log.read_text(encoding="utf-8", errors="replace"))]
    b = pd.DataFrame(filas, columns=["consulta", "batch", "filas", "entrada", "proceso", "duracion_ms"])
    b = b.astype({"batch": int, "filas": int, "entrada": float, "proceso": float, "duracion_ms": int})
    b = b[(b["consulta"] == "alertas") & (b["batch"] > 0) & (b["filas"] > 0)]   # batch 0 = historial del topic
    niveles = pd.read_csv(niv)["nivel_ev_s"].tolist()
    # cada microbatch se asigna al nivel cuya tasa nominal es la más cercana a su tasa de entrada
    b["nivel_ev_s"] = b["entrada"].map(lambda x: min(niveles, key=lambda n: abs(n - x)))
    r = (b.groupby("nivel_ev_s")
          .agg(batches=("batch", "size"), entrada_prom=("entrada", "mean"),
               proceso_prom=("proceso", "mean"), duracion_prom_ms=("duracion_ms", "mean"),
               duracion_max_ms=("duracion_ms", "max"))
          .round(1).reset_index())
    r["al_dia"] = r["proceso_prom"] >= r["entrada_prom"]   # procesa al menos lo que llega
    r["cabe_en_trigger"] = r["duracion_max_ms"] <= 10_000   # trigger de 10 s
    return r


def tabla_md(df):                         # tabla Markdown sin dependencias extra
    filas = [list(map(str, df.columns)), ["---"] * len(df.columns), *df.astype(str).values.tolist()]
    return "\n".join("| " + " | ".join(f) + " |" for f in filas)


# 4. Gráficas ----------------------------------------------------------------------------
def graficas(c, t, s):
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar(t["escenario"], t["mediana_s"], color="#4C78A8")
    ax.scatter(c["escenario"], c["segundos"], color="black", s=12, zorder=3, label="cada corrida")
    for x, y in zip(t["escenario"], t["mediana_s"]):
        ax.annotate(f"{y:.1f} s", (x, y), ha="center", va="bottom")
    ax.set(title="Tiempo del batch por escenario (mediana)", ylabel="segundos",
           xticks=range(3), xticklabels=[f"{e}\n{w}w · {r/1e6:.0f}M"
                                          for e, w, r in t[["escenario", "workers", "registros"]].values])
    ax.legend(); fig.tight_layout(); fig.savefig(DIR / "tiempos_escenarios.png", dpi=120); plt.close(fig)

    if s is not None:
        fig, ax = plt.subplots(figsize=(6, 4))
        ax.plot(s["nivel_ev_s"], s["entrada_prom"], "o-", label="llegan (entrada/s)")
        ax.plot(s["nivel_ev_s"], s["proceso_prom"], "s-", label="procesa (proceso/s)")
        ax.set(title="Streaming: tasa de entrada vs capacidad", xlabel="nivel del productor (ev/s)",
               ylabel="eventos por segundo"); ax.legend(); fig.tight_layout()
        fig.savefig(DIR / "streaming_carga.png", dpi=120); plt.close(fig)


def main():
    c, t = tiempos()
    m, r, s = metricas(t), recursos(), streaming()
    t.to_csv(DIR / "resumen_tiempos.csv", index=False)
    r.to_csv(DIR / "resumen_recursos.csv", index=False)
    partes = ["# Resultados de los experimentos\n", tabla_md(t), "",
              *[f"- **{k}**: {v}" for k, v in m.items()], "", "## Recursos (docker stats)\n",
              tabla_md(r)]
    if s is not None:
        s.to_csv(DIR / "resumen_streaming.csv", index=False)
        partes += ["", "## Carga del streaming\n", tabla_md(s)]
    (DIR / "resumen.md").write_text("\n".join(partes) + "\n", encoding="utf-8")
    graficas(c, t, s)
    print("\n".join(partes))


if __name__ == "__main__":
    main()
