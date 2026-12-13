-- 重点区域作业：Kafka area_list_yz -> MySQL rt_area_snapshot
-- 不做窗口/watermark；按 (cycle_time, area_id) 主键 upsert，保留历史

ADD JAR '/opt/flink/usrlib/flink-sql-connector-kafka-3.1.0-1.18.jar';
ADD JAR '/opt/flink/usrlib/flink-connector-jdbc-3.1.2-1.18.jar';
ADD JAR '/opt/flink/usrlib/mysql-connector-j-8.0.33.jar';

CREATE TABLE kafka_area_list (
  `job`        STRING,
  `cycle_time` STRING,
  `data_time`  STRING,
  cycle_ts AS TO_TIMESTAMP(REPLACE(SUBSTRING(`cycle_time`, 1, 19), 'T', ' ')),
  data_ts  AS TO_TIMESTAMP(REPLACE(SUBSTRING(`data_time`, 1, 19), 'T', ' ')),
  `responses` ARRAY<ROW<
      `payload` ROW<
          `data` ARRAY<ROW<
              `areaId`         STRING,
              `areaName`       STRING,
              `centerPoint`    STRING,
              `districtName`   STRING,
              `congestIndex`   DOUBLE,
              `avgSpeed`       DOUBLE,
              `congestLength`  DOUBLE,
              `congestRatio`   DOUBLE,
              `flowIndex`      DOUBLE,
              `flowRatio`      DOUBLE
          >>
      >
  >>
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-area-list-v1',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.fail-on-missing-field' = 'false'
);

CREATE TEMPORARY VIEW area_list_flat AS
SELECT
  `job`,
  cycle_ts,
  data_ts,
  area_id,
  area_name,
  district_name,
  congest_index,
  avg_speed,
  congest_length_km,
  congest_ratio,
  flow_index,
  flow_ratio,
  TRY_CAST(SPLIT_INDEX(center_point, ',', 0) AS DOUBLE) AS lng,
  TRY_CAST(SPLIT_INDEX(center_point, ',', 1) AS DOUBLE) AS lat
FROM kafka_area_list
CROSS JOIN UNNEST(`responses`[1].`payload`.`data`)
  AS a(area_id, area_name, center_point, district_name,
       congest_index, avg_speed, congest_length_km,
       congest_ratio, flow_index, flow_ratio)
WHERE `job` = 'area_list_yz';

CREATE TABLE area_list_sink (
  cycle_time         TIMESTAMP(3),
  area_id            STRING,
  area_name          STRING,
  district_name      STRING,
  congest_index      DOUBLE,
  avg_speed          DOUBLE,
  congest_length_km  DOUBLE,
  congest_ratio      DOUBLE,
  flow_index         DOUBLE,
  flow_ratio         DOUBLE,
  lng                DOUBLE,
  lat                DOUBLE,
  address            STRING,
  data_time          TIMESTAMP(3),
  PRIMARY KEY (cycle_time, area_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/traffic?useSSL=false&allowPublicKeyRetrieval=true',
  'table-name' = 'rt_area_snapshot',
  'username' = 'root',
  'password' = '<MYSQL_PASSWORD>',
  'sink.buffer-flush.max-rows' = '100',
  'sink.buffer-flush.interval' = '1s'
);

INSERT INTO area_list_sink
SELECT
  cycle_ts,
  area_id,
  COALESCE(area_name, area_id) AS area_name,
  district_name,
  congest_index,
  avg_speed,
  congest_length_km,
  congest_ratio,
  flow_index,
  flow_ratio,
  lng,
  lat,
  CAST(NULL AS STRING) AS address,
  data_ts
FROM area_list_flat
WHERE area_id IS NOT NULL
  AND cycle_ts IS NOT NULL
  AND congest_index IS NOT NULL;
