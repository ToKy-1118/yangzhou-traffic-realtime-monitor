-- 道路排行作业：Kafka road_rank_yz -> MySQL rt_road_snapshot
-- 不做窗口/watermark；按 (cycle_time, road_seg_id) 主键 upsert，保留历史

ADD JAR '/opt/flink/usrlib/flink-sql-connector-kafka-3.1.0-1.18.jar';
ADD JAR '/opt/flink/usrlib/flink-connector-jdbc-3.1.2-1.18.jar';
ADD JAR '/opt/flink/usrlib/mysql-connector-j-8.0.33.jar';

CREATE TABLE kafka_road_rank (
  `job`        STRING,
  `cycle_time` STRING,
  `data_time`  STRING,
  cycle_ts AS TO_TIMESTAMP(REPLACE(SUBSTRING(`cycle_time`, 1, 19), 'T', ' ')),
  data_ts  AS TO_TIMESTAMP(REPLACE(SUBSTRING(`data_time`, 1, 19), 'T', ' ')),
  `responses` ARRAY<ROW<
      `payload` ROW<
          `data` ROW<
              `list` ARRAY<ROW<
                  `roadsegid`     STRING,
                  `roadname`      STRING,
                  `location`      STRING,
                  `index`         STRING,
                  `index_level`   INT,
                  `speed`         STRING,
                  `yongdu_length` STRING,
                  `length`        STRING,
                  `semantic`      STRING
              >>
          >
      >
  >>
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-road-rank-v1',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.fail-on-missing-field' = 'false'
);

CREATE TEMPORARY VIEW road_rank_flat AS
SELECT
  `job`,
  cycle_ts,
  data_ts,
  seg_id,
  road_name,
  TRY_CAST(idx AS DOUBLE)      AS index_value,
  lvl                          AS index_level,
  TRY_CAST(spd AS DOUBLE)      AS speed,
  TRY_CAST(yongdu AS DOUBLE)   AS yongdu_length_km,
  TRY_CAST(len_km AS DOUBLE)   AS length_km,
  TRY_CAST(SPLIT_INDEX(location, ',', 0) AS DOUBLE) AS lng,
  TRY_CAST(SPLIT_INDEX(location, ',', 1) AS DOUBLE) AS lat,
  semantic
FROM kafka_road_rank
CROSS JOIN UNNEST(`responses`[1].`payload`.`data`.`list`)
  AS r(seg_id, road_name, location, idx, lvl, spd, yongdu, len_km, semantic)
WHERE `job` = 'road_rank_yz';

CREATE TABLE road_rank_sink (
  cycle_time        TIMESTAMP(3),
  road_seg_id       STRING,
  road_name         STRING,
  index_value       DOUBLE,
  index_level       INT,
  speed             DOUBLE,
  yongdu_length_km  DOUBLE,
  length_km         DOUBLE,
  lng               DOUBLE,
  lat               DOUBLE,
  semantic          STRING,
  data_time         TIMESTAMP(3),
  PRIMARY KEY (cycle_time, road_seg_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/traffic?useSSL=false&allowPublicKeyRetrieval=true',
  'table-name' = 'rt_road_snapshot',
  'username' = 'root',
  'password' = '<MYSQL_PASSWORD>',
  'sink.buffer-flush.max-rows' = '100',
  'sink.buffer-flush.interval' = '1s'
);

INSERT INTO road_rank_sink
SELECT
  cycle_ts,
  seg_id,
  COALESCE(road_name, seg_id) AS road_name,
  index_value,
  index_level,
  speed,
  yongdu_length_km,
  length_km,
  lng,
  lat,
  semantic,
  data_ts
FROM road_rank_flat
WHERE seg_id IS NOT NULL
  AND cycle_ts IS NOT NULL
  AND index_value IS NOT NULL;
