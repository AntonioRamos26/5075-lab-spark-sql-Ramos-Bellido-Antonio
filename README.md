# 5075-lab-spark-sql-ramosbellido-antonio

**Laboratorio AEE – Pipeline unificado de datos con Spark SQL**
(ETL batch en HDFS + alertas en streaming desde Apache Kafka)

- **Autor:** Antonio Ramos Bellido
- **Módulo:** 5075 – Big Data Aplicado (Máster en IA y Big Data)
- **Caso:** operadora logística de distribución farmacéutica en cadena de frío. Se depuran los CSV históricos de telemetría y se detectan en tiempo casi real los envíos con temperatura crítica (> 8,0 °C).

## 1. Estructura del repositorio

```
5075-lab-spark-sql-ramosbellido-antonio/
├── .gitignore
├── README.md
├── sql/etl_logistica.sql            # Fase 1: pipeline batch 100 % Spark SQL
├── src/streaming_alertas_sql.py     # Fase 2: streaming Kafka + spark.sql()
└── docs/informe_evidencias.pdf      # Informe con capturas comentadas (E1-E5) y referencias IEEE
```

## 2. Arquitectura

| Capa | Tecnología | Función |
|---|---|---|
| Almacenamiento | HDFS (namenode + datanode) | Bronce `/datos/raw`, Plata/Oro `/datos/curated`, alertas `/datos/alertas_termicas`, checkpoints `/checkpoints/alertas_termicas` |
| Mensajería | Apache Kafka (KRaft) | Topic `telemetria-sensores` |
| Cómputo | Apache Spark 3.5.3 (master + worker, 2 cores / 2 GB) | Batch con `spark-sql`, streaming con `spark-submit` |

## 3. Requisitos

- Docker Desktop (recomendado: 4 CPU / 8 GB RAM) y Docker Compose.
- `docker-compose.yml` y `hadoop.env` del aula, en la carpeta **padre** de este repositorio.
- Conexión a internet la primera vez (descarga del paquete `spark-sql-kafka-0-10`).
- Dataset `telemetria_envios.csv` en `lab-data/` (junto al compose).

### Ajustes al `docker-compose.yml` del aula

En el servicio `spark-master`:

```yaml
    ports:
      - "8080:8080"
      - "7077:7077"
      - "4040:4040"   # Spark UI de la 1.ª aplicación (driver)
      - "4041:4041"   # Spark UI de la 2.ª aplicación
    volumes:
      - ./lab-data:/lab-data
      - ./5075-lab-spark-sql-ramosbellido-antonio:/repo   # este repositorio, visible como /repo
```

Si la imagen `apache/spark:3.5.3` no incluye Python (`docker exec spark-master which python3` sin resultado), usar `apache/spark:3.5.3-python3` en `spark-master` y `spark-worker`.

## 4. Despliegue paso a paso

Todos los comandos se ejecutan en PowerShell desde la carpeta que contiene el `docker-compose.yml`.

### Fase 0 – Entorno e ingesta inicial

```powershell
docker compose up -d
docker compose ps
docker exec namenode hdfs dfsadmin -report          # 1 datanode activo
```

Interfaces: NameNode http://localhost:50070 · Spark Master http://localhost:8080 · Adminer http://localhost:8082

```powershell
docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec namenode hdfs dfs -chmod -R 777 /datos /checkpoints
docker exec namenode hdfs dfs -put -f /lab-data/telemetria_envios.csv /datos/raw/
docker exec namenode hdfs dfs -ls -R /datos /checkpoints
```

### Fase 1 – Pipeline batch (`sql/etl_logistica.sql`)

1. Vista temporal `telemetria_raw` sobre el CSV de HDFS (`header 'true'`, `inferSchema 'true'`).
2. Tabla `resumen_rutas` en **Parquet particionado por `zona`**, en `hdfs://namenode:9000/datos/curated/resumen_rutas/`, excluyendo filas con `temperatura_c IS NULL` o `retraso_min < 0` y agrupando por `id_ruta, zona` (`total_envios`, `retraso_medio_min` y `temp_media_c`, redondeadas a 2 decimales).
3. `EXPLAIN EXTENDED` de la agregación.
4. Consultas de comprobación.

```powershell
docker exec -it -w /tmp -e HADOOP_USER_NAME=root spark-master /opt/spark/bin/spark-sql `
  --master spark://spark-master:7077 --conf spark.cores.max=1 `
  --conf spark.sql.warehouse.dir=/tmp/spark-warehouse `
  -f /repo/sql/etl_logistica.sql

docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

> **Si se vuelve a ejecutar**, borrar antes la salida: `docker exec namenode hdfs dfs -rm -r -f /datos/curated/resumen_rutas` (Spark no permite un CTAS sobre una ubicación no vacía).
> `-w /tmp` hace que `metastore_db/` y `spark-warehouse/` se creen dentro del contenedor y no ensucien el repositorio.

**Resultado obtenido:** 500 filas de entrada → 450 válidas → **13 filas** en `resumen_rutas`; la suma de `total_envios` por zona es 450.

| Zona | Rutas | Envíos |
|---|---|---|
| Centro | 3 | 87 |
| Este | 2 | 84 |
| Norte | 3 | 89 |
| Oeste | 2 | 95 |
| Sur | 3 | 95 |

### Fase 2 – Streaming desde Kafka (`src/streaming_alertas_sql.py`)

Patrón híbrido: Python solo lee (`readStream`) y escribe (`writeStream`); el parseo `from_json` con esquema explícito y el filtro `temperatura_c > 8.0` están íntegramente en `spark.sql()` sobre la vista `kafka_raw`. Salida en Parquet, modo `append`, `trigger(processingTime="10 seconds")` y `checkpointLocation` en HDFS.

**1. Crear el topic**

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:29092
```

**2. Lanzar el streaming (terminal 1, se deja abierta)**

```powershell
docker exec -it -w /tmp -e HADOOP_USER_NAME=root spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 `
  --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.cores.max=1 --executor-memory 1g `
  /repo/src/streaming_alertas_sql.py
```

**3. Enviar mensajes de prueba (terminal 2)**

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic telemetria-sensores
```

```json
{"id_envio":"T-001","id_ruta":"RUTA-N01","temperatura_c":4.5,"marca_tiempo":"2026-12-01T10:00:00"}
{"id_envio":"T-002","id_ruta":"RUTA-S02","temperatura_c":9.3,"marca_tiempo":"2026-12-01T10:01:00"}
{"id_envio":"T-003","id_ruta":"RUTA-C01","temperatura_c":7.9,"marca_tiempo":"2026-12-01T10:02:00"}
{"id_envio":"T-004","id_ruta":"RUTA-E01","temperatura_c":11.2,"marca_tiempo":"2026-12-01T10:03:00"}
{"id_envio":"T-005","id_ruta":"RUTA-O02","temperatura_c":8.0,"marca_tiempo":"2026-12-01T10:04:00"}
{"id_envio":"T-006","id_ruta":"RUTA-N02","temperatura_c":8.6,"marca_tiempo":"2026-12-01T10:05:00"}
```

La fecha lleva `T` (formato ISO) para que `from_json` la interprete como `TIMESTAMP`. Cada mensaje se envía **una sola vez** con `id_envio` único.
Alertas esperadas: **T-002, T-004 y T-006** (T-005 vale exactamente 8,0 y no supera el umbral).

**4. Verificar**

```powershell
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas/
docker exec -it -w /tmp -e HADOOP_USER_NAME=root spark-master /opt/spark/bin/spark-sql --master local[1] -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio'
```

### Prueba de resiliencia (checkpointing)

1. Con las 3 alertas ya procesadas: `docker exec namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/` (antes).
2. Parar el streaming con `Ctrl+C`.
3. Con el proceso parado, enviar dos alertas nuevas:
   ```json
   {"id_envio":"T-007","id_ruta":"RUTA-S01","temperatura_c":10.5,"marca_tiempo":"2026-12-01T11:00:00"}
   {"id_envio":"T-008","id_ruta":"RUTA-E02","temperatura_c":12.0,"marca_tiempo":"2026-12-01T11:01:00"}
   ```
4. Relanzar el mismo `spark-submit` y esperar ~30 s.
5. Repetir el `ls -R` del checkpoint y de `/datos/alertas_termicas/` (ficheros nuevos en `offsets/` y `commits/`).
6. Comprobar que no hay pérdidas ni duplicados:
   ```powershell
   docker exec -it -w /tmp -e HADOOP_USER_NAME=root spark-master /opt/spark/bin/spark-sql --master local[1] -e 'SELECT id_envio, COUNT(*) AS n FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` GROUP BY id_envio ORDER BY id_envio'
   ```
   Resultado esperado: 5 filas (T-002, T-004, T-006, T-007, T-008), todas con `n = 1`.

   **Resultado obtenido:** 5 filas (T-002, T-004, T-006, T-007, T-008), todas con `n = 1`. Antes de parar, el checkpoint tenía `offsets/0-4` y `commits/0-4`; tras relanzar solo aparecen `offsets/5` y `commits/5` (un único batch nuevo con las dos alertas pendientes), sin pérdidas ni duplicados.

> Para repetir la prueba desde cero hay que dejar los tres elementos coherentes: topic, salida y checkpoint.
> ```powershell
> docker exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic telemetria-sensores --bootstrap-server kafka:29092
> docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
> docker exec namenode hdfs dfs -rm -r -f /datos/alertas_termicas /checkpoints/alertas_termicas
> docker exec namenode hdfs dfs -mkdir -p /datos/alertas_termicas /checkpoints/alertas_termicas
> docker exec namenode hdfs dfs -chmod -R 777 /datos /checkpoints
> ```

### Fase 3 – Auditoría en la Spark Web UI

La UI del driver solo existe mientras la aplicación está viva, por lo que el batch se lanza en modo interactivo y la sesión se mantiene abierta durante las capturas:

```powershell
docker exec namenode hdfs dfs -rm -r -f /datos/curated/resumen_rutas
docker exec -it -w /tmp -e HADOOP_USER_NAME=root spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.cores.max=1 --conf spark.sql.warehouse.dir=/tmp/spark-warehouse
spark-sql> source /repo/sql/etl_logistica.sql;
```

Abrir http://localhost:4040 (o 4041 si hay otra aplicación activa) y capturar: **Jobs → DAG Visualization → Event Timeline / Summary Metrics → Executors**.

**Resultado obtenido:** el `GROUP BY id_ruta, zona` genera un `Exchange` que separa dos stages (el segundo, con `AQEShuffleRead` + `WriteFiles`). El shuffle mueve 13 registros (1,4 KiB) a partir de 450 de entrada, y con AQE cada stage ejecuta una sola tarea.

## 5. Evidencias

| Evidencia | Contenido | Dónde |
|---|---|---|
| **E1** | `etl_logistica.sql` ejecutado sin errores con `spark-sql -f` | Informe §2.1 |
| **E2** | `hdfs dfs -ls -R` con particiones `zona=` y `.parquet` + `EXPLAIN EXTENDED` comentado | Informe §2.2 |
| **E3** | `streaming_alertas_sql.py` (`createOrReplaceTempView` + `spark.sql` + `from_json` + `checkpointLocation`) | Informe §3.1 |
| **E4** | Productor Kafka, ficheros en `/datos/alertas_termicas/` y checkpoint tras el reinicio | Informe §3.2 |
| **E5** | DAG, Event Timeline, Summary Metrics y Executors | Informe §4 |

## 6. Conclusiones técnicas

- **Un solo motor y un solo lenguaje.** Batch y streaming comparten la lógica declarativa en SQL; en el streaming solo las entradas y salidas se codifican en Python.
- **Catalyst.** El `EXPLAIN EXTENDED` muestra poda de columnas (`ReadSchema` con 4 de 7 columnas), empuje de filtros (`PushedFilters`), inferencia de `isnotnull(retraso_min)` a partir de `retraso_min >= 0` y agregación en dos fases (`HashAggregate` parcial → `Exchange hashpartitioning` → `HashAggregate` final) bajo `AdaptiveSparkPlan`.
- **Shuffle.** Lo dispara el `GROUP BY id_ruta, zona`. Gracias a la agregación parcial, 450 registros de entrada viajan como 13 registros (1,4 KiB). Con AQE el stage posterior ejecuta una sola tarea.
- **Parquet particionado.** Un directorio por zona (5 en total) con un fichero `.snappy.parquet` cada uno, que permite leer solo las zonas necesarias.
- **Checkpointing.** El `checkpointLocation` en HDFS guarda los offsets procesados (`offsets/`, `commits/`), de modo que un reinicio continúa donde quedó el flujo y no desde cero.
- **Observación operativa.** Los ficheros Parquet quedan con replicación 3 aunque el clúster tenga un único datanode (valor por defecto del cliente); en producción se ajustaría `dfs.replication`.

## 7. Referencias

[1] Apache Software Foundation, "Spark SQL, DataFrames and Datasets Guide," *Apache Spark Documentation*. [Online]. Available: https://spark.apache.org/docs/latest/sql-programming-guide.html

[2] Apache Software Foundation, "Structured Streaming Programming Guide," *Apache Spark Documentation*. [Online]. Available: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html

[3] Apache Software Foundation, "Web UI," *Apache Spark Documentation*. [Online]. Available: https://spark.apache.org/docs/latest/web-ui.html
