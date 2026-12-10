from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("StreamingAlertasEnriquecidasSQL")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

catalogo_df = spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
catalogo_df.createOrReplaceTempView("catalogo_rutas")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "latest")
    .load()
)
kafka_df.createOrReplaceTempView("kafka_raw")

alertas_enriquecidas_df = spark.sql("""
    WITH eventos AS (
        SELECT
            from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, retraso_min INT, timestamp STRING'
            ) AS data
        FROM kafka_raw
    ),
    alertas AS (
        SELECT
            data.id_envio,
            data.id_ruta,
            data.temperatura_c,
            data.retraso_min,
            data.timestamp
        FROM eventos
        WHERE data.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        c.zona,
        a.temperatura_c,
        c.temp_media_c,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta,
        a.timestamp
    FROM alertas a
    LEFT JOIN catalogo_rutas c
        ON a.id_ruta = c.id_ruta
""")

alertas_enriquecidas_df.explain(True)

query = (
    alertas_enriquecidas_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
    .start()
)

query.awaitTermination()