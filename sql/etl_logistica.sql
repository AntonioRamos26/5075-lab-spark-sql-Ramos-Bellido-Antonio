-- 1. Vista temporal sobre el CSV en HDFS (capa Bronce)
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);

-- 2. Tabla Parquet particionada por zona (capa Plata/Oro)
DROP TABLE IF EXISTS resumen_rutas;

CREATE TABLE resumen_rutas
USING PARQUET
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT id_ruta,
       COUNT(*)                      AS total_envios,
       ROUND(AVG(retraso_min), 2)    AS retraso_medio_min,
       ROUND(AVG(temperatura_c), 2)  AS temp_media_c,
       zona                          -- la columna de partición va la última
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 3. Plan de Catalyst
EXPLAIN EXTENDED
SELECT id_ruta, zona, COUNT(*) AS total_envios,
       ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
       ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 4. Comprobación
SELECT zona, COUNT(*) AS rutas, SUM(total_envios) AS envios
FROM resumen_rutas GROUP BY zona ORDER BY zona;   -- la suma total debe ser 450

SELECT * FROM resumen_rutas ORDER BY zona, id_ruta;