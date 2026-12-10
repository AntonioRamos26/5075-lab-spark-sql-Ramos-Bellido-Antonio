CREATE OR REPLACE TEMPORARY VIEW raw_telemetria
USING csv
OPTIONS (
  path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
  header "true",
  inferSchema "true"
);

INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados'
USING parquet
SELECT
  *,
  CASE
    WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
    WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
    WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
  END AS motivo_rechazo
FROM raw_telemetria
WHERE temperatura_c IS NULL OR retraso_min < 0;

SELECT
  COUNT(*) AS total_leidos,
  SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 0 ELSE 1 END) AS registros_validos,
  SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1 ELSE 0 END) AS registros_cuarentena,
  ROUND(
    (SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 0 ELSE 1 END) * 100.0) / COUNT(*),
    2
  ) AS porcentaje_integridad
FROM raw_telemetria;