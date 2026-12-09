# Reglas de calidad de datos [4.3]

Implementadas una sola vez en `common/quality.py` e importadas por el flujo batch y por el flujo streaming, para que ambos apliquen exactamente las mismas reglas.

## Política

Una medición es **válida** si todos sus campos están presentes y dentro del rango admisible. Si falla al menos una regla, se **rechaza**: no entra a los indicadores y se guarda en `/datos/rejected/` con la lista de motivos (`motivos`, separados por `;`). Solo una medición válida puede generar una alerta o contar como evento crítico.

## Reglas

| Campo | Regla | Motivo registrado | Justificación |
|---|---|---|---|
| `event_id` | Obligatorio | `event_id_faltante` | Sin identificador no se puede deduplicar ni rastrear el evento |
| `device_id` | Obligatorio | `device_id_faltante` | Necesario para el indicador por dispositivo |
| `timestamp` | Obligatorio, formato `yyyy-MM-dd HH:mm:ss` | `timestamp_faltante` | Necesario para agrupar por día y para las ventanas de tiempo del evento |
| `region` | Obligatorio | `region_faltante` | Necesario para los indicadores por región |
| `protocol` | Obligatorio, uno de LoRaWAN, NB-IoT, Zigbee, Wi-Fi | `protocol_faltante`, `protocol_desconocido` | Catálogo cerrado de tecnologías de comunicación |
| `temperature` | Número entre **-10 y 60 °C** | `temperature_faltante`, `temperature_fuera_rango` | Ver justificación abajo |
| `humidity` | Número entre 0 y 100 % | `humidity_faltante`, `humidity_fuera_rango` | Es un porcentaje |
| `soil_moisture` | Número entre 0 y 100 % | `soil_moisture_faltante`, `soil_moisture_fuera_rango` | Es un porcentaje |
| `battery_level` | Número entre 0 y 100 % | `battery_level_faltante`, `battery_level_fuera_rango` | Es un porcentaje |
| `water_turbidity` | Número entre 0 y 1000 NTU | `water_turbidity_faltante`, `water_turbidity_fuera_rango` | Rango de medición típico de un turbidímetro de campo; un valor negativo es imposible |
| `solar_battery_level` | Número entre 0 y 100 % | `solar_battery_level_faltante`, `solar_battery_level_fuera_rango` | Es un porcentaje |

Un valor que no se puede convertir a número o a fecha se trata como faltante: todo se lee como texto (`ESQUEMA_ENTRADA`) y se convierte con `cast`, de modo que un dato mal escrito no detiene el job.

### Rango de temperatura: -10 °C a 60 °C

- Las zonas agrícolas consideradas (Antioquia, Valle del Cauca, Meta, Huila, Tolima y Córdoba) tienen temperaturas ambiente que en la práctica están entre unos 5 °C y 42 °C.
- Un sensor de campo típico (por ejemplo, DHT22 o SHT3x) mide entre -40 °C y 80-125 °C, así que el sensor puede reportar valores fuera del clima real cuando falla.
- Se deja un margen amplio sobre el clima real (-10 a 60 °C) para no descartar extremos legítimos. Lo que queda fuera (por ejemplo -99, 85 o 999) se interpreta como falla del sensor, no como clima.

## Duplicados

- **Batch:** se conserva una fila por `event_id` (`deduplicar`). Las filas sin `event_id` no se comparan entre sí (Spark trataría todos los nulos como la misma clave); pasan a la validación y se rechazan por `event_id_faltante`.
- **Streaming:** `dropDuplicatesWithinWatermark("event_id")` sobre el tiempo del evento.
- Los duplicados eliminados se cuentan aparte; no se consideran mediciones inválidas.

## Eventos críticos (parámetros del examen)

| Alerta | Condición |
|---|---|
| `alerta_temperatura` | temperatura > 35 °C |
| `alerta_suelo` | humedad del suelo < 20 % |
| `alerta_bateria` | batería < 15 % |

`es_critico` = al menos una de las tres. Los umbrales están en `UMBRALES` y se pueden cambiar en un solo lugar.

## Resultado sobre el histórico de 1.020.000 filas (semilla 42)

| Concepto | Filas |
|---|---|
| Leídas | 1.020.000 |
| Duplicados eliminados | 19.978 |
| Válidas | 970.211 (97,0 %) |
| Rechazadas | 29.811 |
| Eventos críticos | 131.580 |

Las cifras definitivas se registran al ejecutar el job batch en el clúster (fase 4).
