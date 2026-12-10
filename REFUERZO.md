# Práctica de refuerzo: Spark SQL

**Asignatura:** Sistemas de Big Data  
**Módulo:** 5074 / 5075  
**Ciclo:** Curso de Especialización en Inteligencia Artificial y Big Data  
**Alumnado:** Ángel Postigo Rodríguez y Antonio Ramos Bellido  
**Metodología:** Pair programming  
**Rama:** `refuerzo-spark-sql`

Este documento recoge las evidencias de ejecución de las prácticas de refuerzo sobre Spark SQL: cuarentena e integridad de datos en batch, enriquecimiento híbrido Stream-Static en tiempo real y auditoría del plan de ejecución en Catalyst y Spark Web UI.

---

## Evidencia E1 — Capa de cuarentena e integridad en Batch

**Script:** [`sql/auditoria_calidad.sql`](sql/auditoria_calidad.sql)

El proceso de auditoría aisla en formato Parquet, dentro de `/datos/cuarentena/batch_rechazados/`, los registros que no cumplen las reglas de integridad por tener `temperatura_c IS NULL` o `retraso_min < 0`.

Cada registro rechazado recibe una etiqueta en `motivo_rechazo`:

- `TEMP_NULA`: la temperatura es nula.
- `RETRASO_NEGATIVO`: el retraso es negativo.
- `MULTIPLE`: el registro incumple ambas condiciones.

### Resultados obtenidos

| Concepto | Resultado |
|---|---:|
| Registros leídos | 500 |
| Registros válidos | 450 |
| Registros en cuarentena | 50 |
| Integridad | **90.00%** |

![Captura de evidencia E1](evidencias/Evidencia%20E1.png)

---

## Evidencia E2 — Enriquecimiento Stream-Static en tiempo real

**Script:** [`src/streaming_enriquecido_sql.py`](src/streaming_enriquecido_sql.py)

La solución utiliza el patrón híbrido siguiente:

1. Los datos procedentes de Kafka se representan como el DataFrame temporal `kafka_raw`.
2. Mediante `createOrReplaceTempView`, los datos estáticos se cargan desde el catálogo Parquet como `catalogo_rutas`.
3. A continuación, se ejecuta el enriquecimiento con `spark.sql()` y un `LEFT JOIN` entre ambas vistas:

   ```sql
   FROM kafka_raw k
   LEFT JOIN catalogo_rutas c
     ON k.id_ruta = c.id_ruta
   ```

El `LEFT JOIN` conserva los eventos aunque su ruta no exista en el catálogo estático. Para cada envío válido se calcula la desviación respecto de la temperatura media de la ruta:

```text
desviacion_c = temperatura_c - temp_media_c
```

El nivel de alerta se determina así:

- `CRITICA` si `temperatura_c >= 12.0 °C`.
- `ALTA` si `temperatura_c > 8.0 °C`.

Las alertas resultantes se escriben en `/datos/alertas_enriquecidas/`. El proceso utiliza `/checkpoints/alertas_enriquecidas/` como directorio de puntos de control para garantizar la recuperación y continuidad del streaming.

### Eventos de prueba

Se emitieron cinco eventos:

| Evento | Ruta | Temperatura |
|---|---|---:|
| E101 | RUTA-C01 | 9.5 °C |
| E102 | RUTA-N01 | 13.2 °C |
| E103 | RUTA-C01 | 5.0 °C |
| E104 | RUTA-999 | 11.0 °C |
| E105 | RUTA-S01 | 14.5 °C |

El envío `E103`, con 5.0 °C, fue filtrado por el proceso porque no supera el umbral de temperatura de `> 8.0 °C`. Se generaron cuatro alertas:

| id_envio | id_ruta | zona | temperatura_c | desviacion_c | nivel_alerta |
|---|---|---|---:|---:|---|
| E101 | RUTA-C01 | Centro | 9.5 | 4.09 | ALTA |
| E102 | RUTA-N01 | Norte | 13.2 | 8.02 | CRITICA |
| E104 | RUTA-999 | NULL | 11.0 | NULL | ALTA |
| E105 | RUTA-S01 | Sur | 14.5 | 9.68 | CRITICA |

El resultado de `E104` demuestra que el `LEFT JOIN` conserva la alerta incluso cuando la ruta `RUTA-999` no existe en el catálogo.

![Captura de evidencia E2](evidencias/EvidenciaE2.png)

---

## Evidencia E3 — Auditoría de Catalyst y Spark Web UI

### Extracto del Physical Plan

```text
* BroadcastHashJoin LeftOuter BuildRight (9)
   :- * Project (4)
   :  +- Project (3)
   :     +- Filter (2)
   :        +- MicroBatchScan (1)
   +- BroadcastExchange (8)
      +- * Filter (7)
         +- * ColumnarToRow (6)
            +- Scan parquet  (5)
```

El detalle del plan confirma `MicroBatchScan` para la fuente Kafka y `Scan parquet` para `catalogo_rutas`, con `BroadcastExchange` sobre este último y `BroadcastHashJoin LeftOuter BuildRight`.

### Capturas

![DAG de E3](evidencias/EvidenciaE3.png)

![Plan físico detallado de E3](evidencias/EvidenciaE3b.png)

![Pestaña Stages de E3](evidencias/EvidenciaE3c.png)

### Respuestas técnicas

**1. ¿Por qué Catalyst aplica `BroadcastHashJoin` y por qué es preferible a `SortMergeJoin` en streaming?**  
Catalyst selecciona `BroadcastHashJoin` porque `catalogo_rutas` contiene 13 filas y ocupa aproximadamente 6.7 KiB en Parquet o 2.0 MiB en memoria, por debajo de `spark.sql.autoBroadcastJoinThreshold` (10 MB). Es preferible a `SortMergeJoin` en Structured Streaming porque evita el shuffle y la ordenación por red de los eventos de Kafka en cada micro-batch: el catálogo pequeño se transmite una vez y el join se resuelve localmente, con una latencia mínima de 20 ms en el broadcast.

**2. Comparativa de Stages y Shuffle Read/Write frente a `etl_logistica.sql`**  
En [`sql/etl_logistica.sql`](sql/etl_logistica.sql), el `GROUP BY` provoca un `Exchange hashpartitioning(..., 200)` y genera tráfico de shuffle. En el proceso Stream-Static analizado, cada micro-batch se ejecuta en 2 stages, con **0 B de Shuffle Read** y **0 B de Shuffle Write**.

---

## Referencias

[1] Apache Spark, «Tuning Spark,» *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html

[2] Apache Spark, «Monitoring and Instrumentation — Web UI,» *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html

[3] Apache Spark, «Structured Streaming Joins,» *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#stream-static-joins

[4] «Real Decreto 279/2021, de 20 de abril, por el que se establecen la formación profesional en el ámbito del Sistema Educativo y el Catálogo de títulos profesionales,» *Boletín Oficial del Estado*, núm. 109, 6 de mayo de 2021. [En línea]. Disponible: https://www.boe.es/buscar/
