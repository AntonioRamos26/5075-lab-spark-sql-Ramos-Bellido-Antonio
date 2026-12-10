create or replace temporary view raw_telemetria
using csv
options (
    path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
    header "true",
    inferSchema "true"
);

INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados'
USING parquet
select *,
    case
        when temperatura_c is null and retraso_min < 0 then 'MULTIPLE'
        when temperatura_c is null then 'TEMP_NULA'
        when retraso_min < 0 then 'RETRASO_NEGATIVO'
    end as motivo_rechazo
from raw_telemetria
where temperatura_c is null or retraso_min < 0;

select
    count(*) as total_leidos,
    sum(case when temperatura_c is null or retraso_min < 0 then 0 else 1 end) as registros_validos,
    sum(case when temperatura_c is null or retraso_min < 0 then 1 else 0 end) as registros_cuarentena,
    round((sum(case when temperatura_c is null or retraso_min < 0 then 0 else 1 end) * 100.0) / count(*), 2) as porcentaje_integridad
from raw_telemetria;