# Resultados de los experimentos

| escenario | workers | registros | corridas | mediana_s | min_s | max_s | registros_por_s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | 1 | 1000000 | 3 | 38.7 | 38.3 | 40.5 | 25840.0 |
| B | 2 | 1000000 | 3 | 34.0 | 33.9 | 35.1 | 29412.0 |
| C | 2 | 5000000 | 3 | 59.6 | 58.1 | 60.3 | 83893.0 |

- **speedup_A_B**: 1.14
- **eficiencia_2w**: 0.57
- **factor_tiempo_C_B**: 1.75

## Recursos (docker stats)

| escenario | rol | cpu_prom_pct | cpu_max_pct | mem_max_mib |
| --- | --- | --- | --- | --- |
| A | spark-worker-1 | 136.2 | 204.7 | 1270.8 |
| B | spark-worker-1 | 112.8 | 202.8 | 1075.2 |
| B | spark-worker-2 | 107.0 | 201.6 | 1034.2 |
| C | spark-worker-1 | 144.6 | 215.4 | 1605.6 |
| C | spark-worker-2 | 147.0 | 203.6 | 1517.6 |

## Carga del streaming

| nivel_ev_s | batches | entrada_prom | proceso_prom | duracion_prom_ms | duracion_max_ms | al_dia | cabe_en_trigger |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 50 | 5 | 51.0 | 432.0 | 1195.2 | 1413 | True | True |
| 200 | 7 | 211.1 | 1919.3 | 1163.7 | 1897 | True | True |
| 500 | 7 | 548.8 | 5103.2 | 1153.0 | 1854 | True | True |
| 1000 | 5 | 1019.2 | 8892.7 | 1226.6 | 1701 | True | True |
