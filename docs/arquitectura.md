# Arquitectura de la solución [4.1]

> Borrador. La arquitectura propuesta es **Lambda simplificada**; si se cambia a Kappa, se reescriben las secciones 2 y 3.

## 1. Necesidades del caso

| Necesidad | Implicación |
|---|---|
| Datos históricos (≥1M registros) que deben poder **reprocesarse** | Almacenamiento inmutable de los datos crudos y un flujo batch que se pueda volver a ejecutar completo |
| Registros nuevos continuos con **alertas** (temp > 35 °C, suelo < 20 %, batería < 15 %) | Flujo de baja latencia que procese eventos a medida que llegan |
| Indicadores por región/día/dispositivo | Agregaciones grandes sobre todo el historial |
| Indicadores continuos (ventanas de 1 min) | Agregaciones con tiempo del evento en streaming |
| Verificar distribución, carga y fallos | Componentes distribuidos (HDFS, Spark) con UI y métricas |

## 2. Comparación de arquitecturas de referencia

| Criterio | Simple (solo batch) | Lambda | Kappa |
|---|---|---|---|
| Idea | Se carga y procesa por lotes periódicamente | Capa batch (historial completo) + capa de velocidad (tiempo real) + capa de servicio | Todo es un flujo; el historial se reproduce desde el log de eventos |
| Alertas en tiempo real | No | Sí (capa de velocidad) | Sí |
| Reprocesamiento histórico | Volver a ejecutar el lote | Volver a ejecutar la capa batch sobre los datos crudos inmutables en HDFS | Releer el log (Kafka con retención larga o copia en HDFS) desde el offset 0 |
| Limitaciones | No cumple la detección continua | Dos rutas de código que pueden divergir; más componentes que operar | Requiere retención larga en Kafka (costo de almacenamiento); reprocesar ≥1M eventos por streaming es más lento y complejo de verificar |
| Encaje con el enunciado | Insuficiente | Alto: el enunciado pide batch en Spark sobre HDFS **y** streaming con Kafka | Posible, pero hay que justificar que el batch no es una segunda ruta productiva |

## 3. Decisión: Lambda simplificada

Se elige Lambda porque el caso tiene dos necesidades distintas que el enunciado pide atender por separado: reprocesar e indicar sobre el historial completo (batch) y detectar condiciones críticas en tiempo casi real (streaming).

**Cómo se mitiga la principal desventaja (duplicación de lógica):** las reglas de calidad y los umbrales viven en un único módulo Python compartido (`common/quality.py` o equivalente) que importan tanto el job batch como el job de streaming. Así las reglas se mantienen coherentes, como exige [4.3].

**Reprocesamiento:** los datos crudos se guardan inmutables en `hdfs:///datos/raw`. Cualquier cambio de regla se aplica volviendo a ejecutar el job batch, que reescribe `processed` y `results`.

## 4. Componentes

| Capa | Componente | Función |
|---|---|---|
| Fuentes | Generador histórico (Python) | Crea ≥1M registros con duplicados, faltantes e inválidos; semilla fija |
| Fuentes | Productor continuo (Python) | Publica eventos JSON en Kafka con frecuencia configurable |
| Ingesta | Script de carga a HDFS | Sube el histórico a `raw/` |
| Ingesta | Apache Kafka (1 broker, topic multipartición) | Cola de eventos continuos, desacopla productor y consumidor |
| Almacenamiento | HDFS (1 NameNode, 2 DataNodes, replicación 2) | Datos crudos, procesados (Parquet), resultados y checkpoints |
| Procesamiento batch | Spark (1 Master, 2 Workers) | Validación, limpieza, Parquet e indicadores; un indicador con RDD `map`/`reduceByKey` |
| Procesamiento streaming | Spark Structured Streaming | Validación, alertas y promedio por región en ventanas de 1 min (event time + watermark) |
| Servicio / consulta | Parquet en HDFS + Spark SQL desde JupyterLab | Consulta de indicadores y alertas |
| Monitoreo | UI NameNode, UI Spark Master/aplicación, logs de Docker, métricas de streaming | Verificación de estado, distribución y rendimiento |

## 5. Ciclo de vida de los datos

```
raw/ (crudo, inmutable) → processed/ (validado, Parquet) → results/ (indicadores, alertas)
```

| Zona HDFS | Contenido | Formato | Retención |
|---|---|---|---|
| `/datos/raw/` | Histórico tal como se generó | CSV/JSON | Permanente (base del reprocesamiento) |
| `/datos/processed/` | Registros válidos y deduplicados | Parquet particionado | Se regenera desde raw |
| `/datos/rejected/` | Registros inválidos con motivo | Parquet | Para auditoría de calidad |
| `/datos/results/batch/` | Indicadores batch | Parquet | Se regenera |
| `/datos/results/streaming/` | Alertas e indicadores por ventana | Parquet | Acumulativa |
| `/checkpoints/` | Estado de las consultas streaming | Interno de Spark | Mientras viva la consulta |

## 6. Diagrama

```mermaid
flowchart LR
  subgraph Fuentes
    G[Generador histórico]
    P[Productor continuo]
  end
  subgraph Ingesta
    I[Script de carga HDFS]
    K[(Kafka topic\nmultipartición)]
  end
  subgraph HDFS[HDFS · NN + 2 DN · rep 2]
    RAW[/raw/]
    PROC[/processed/ Parquet/]
    RES[/results/]
    CK[/checkpoints/]
  end
  subgraph Spark[Spark · Master + 2 Workers]
    B[Job batch\nDataFrame + RDD]
    S[Structured Streaming\nalertas + ventanas 1 min]
  end
  Q[JupyterLab · Spark SQL]
  M[Monitoreo: UI HDFS, UI Spark, logs]
  G --> I --> RAW --> B --> PROC
  B --> RES
  P --> K --> S --> RES
  S --> CK
  RES --> Q
  PROC --> Q
  M -.-> HDFS
  M -.-> Spark
  M -.-> K
```

## 7. Pendiente

- [ ] Fijar versiones de imágenes (fase 2) y añadirlas a la tabla de componentes
- [ ] Exportar el diagrama como imagen para el informe y la presentación
