from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("streaming_alertas_sql").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Python: SOLO lectura continua desde Kafka
kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "earliest")
    .load()
)
kafka_df.createOrReplaceTempView("kafka_raw")

# SQL: parseo JSON + filtro crítico (toda la lógica de negocio)
alertas = spark.sql("""
    SELECT data.id_envio, data.id_ruta, data.temperatura_c, data.marca_tiempo
    FROM (
        SELECT from_json(
                 CAST(value AS STRING),
                 'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
               ) AS data
        FROM kafka_raw
    )
    WHERE data.temperatura_c > 8.0
""")

# Python: SOLO escritura
query = (
    alertas.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()