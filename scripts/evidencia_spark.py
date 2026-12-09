"""Evidencia de ejecución distribuida [4.4]: consulta la API REST del Spark History Server
y muestra, para una aplicación ya terminada, sus executors y cada stage con sus tareas
repartidas por executor y los bytes de shuffle.

Uso (desde la raíz del repo):
    docker compose exec jupyter python3 /workspace/scripts/evidencia_spark.py                  # última gdm-batch
    docker compose exec jupyter python3 /workspace/scripts/evidencia_spark.py gdm-mapreduce-criticos
"""
import json
import sys
from urllib.request import urlopen

API = "http://spark-history:18080/api/v1"


def get(ruta):
    with urlopen(f"{API}{ruta}") as r:
        return json.load(r)


def kb(n):
    return f"{n / 1024:,.1f} KB"


nombre = sys.argv[1] if len(sys.argv) > 1 else "gdm-batch"
apps = [a for a in get("/applications") if a["name"] == nombre]   # vienen de la más reciente a la más antigua
if not apps:
    sys.exit(f"No hay aplicaciones '{nombre}' en el History Server")
app = apps[0]
aid = app["id"]
print(f"Aplicación {nombre} ({aid}), duración {app['attempts'][0]['duration'] / 1000:.1f} s")

# Executors: quién trabajó y cuántas tareas hizo cada uno
host = {}
print("\nExecutors")
for e in get(f"/applications/{aid}/allexecutors"):
    host[e["id"]] = e["hostPort"].split(":")[0]
    print(f"  {e['id']:>6}  {host[e['id']]:<16} núcleos={e['totalCores']}  tareas={e['totalTasks']}")

# Stages: tareas por executor y shuffle (el shuffle marca el límite entre stages)
print("\nStages (del primero al último)")
print(f"  {'id':>3}  {'tareas':>6}  {'seg':>5}  {'shuffle escrito':>15}  {'shuffle leído':>13}  tareas por executor  operación")
for s in sorted(get(f"/applications/{aid}/stages"), key=lambda s: s["stageId"]):
    if s["status"] == "SKIPPED":   # Spark reutilizó un resultado ya calculado (shuffle o caché)
        print(f"  {s['stageId']:>3}  omitido: reutiliza un resultado anterior")
        continue
    det = get(f"/applications/{aid}/stages/{s['stageId']}/{s['attemptId']}")
    reparto = ", ".join(f"{host.get(ex, ex)}:{v['succeededTasks']}"
                        for ex, v in sorted(det["executorSummary"].items()))
    seg = det["executorRunTime"] / 1000
    print(f"  {s['stageId']:>3}  {s['numTasks']:>6}  {seg:>5.1f}  {kb(s['shuffleWriteBytes']):>15}  "
          f"{kb(s['shuffleReadBytes']):>13}  {reparto:<19}  {s['name'][:45]}")
