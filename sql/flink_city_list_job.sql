-- 城市快照作业：Kafka city_list -> MySQL rt_city_snapshot
-- 不做窗口/watermark；按 (cycle_time, city_code) 主键 upsert，保留历史
-- Kafka group 必须独立，避免和 Python consumer 抢分区

ADD JAR '/opt/flink/usrlib/flink-sql-connector-kafka-3.1.0-1.18.jar';
ADD JAR '/opt/flink/usrlib/flink-connector-jdbc-3.1.2-1.18.jar';
ADD JAR '/opt/flink/usrlib/mysql-connector-j-8.0.33.jar';

CREATE TABLE kafka_city_list (
  `job`         STRING,
  `cycle_time`  STRING,
  `data_time`   STRING,
  `ingest_time` STRING,
  cycle_ts  AS TO_TIMESTAMP(REPLACE(SUBSTRING(`cycle_time`, 1, 19), 'T', ' ')),
  data_ts   AS TO_TIMESTAMP(REPLACE(SUBSTRING(`data_time`, 1, 19), 'T', ' ')),
  ingest_ts AS TO_TIMESTAMP(REPLACE(SUBSTRING(`ingest_time`, 1, 19), 'T', ' ')),
  `responses` ARRAY<ROW<
      `payload` ROW<
          `data` ROW<
              `list` ARRAY<ROW<
                  `citycode`    STRING,
                  `cityname`    STRING,
                  `index`       STRING,
                  `last_index`  STRING,
                  `index_level` INT,
                  `speed`       STRING,
                  `weekRate`    DOUBLE,
                  `city_center` STRING
              >>
          >
      >
  >>
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-city-list-v1',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.fail-on-missing-field' = 'false'
);

CREATE TEMPORARY VIEW city_list_flat AS
SELECT
  `job`,
  cycle_ts,
  data_ts,
  ingest_ts,
  citycode,
  cityname,
  TRY_CAST(idx AS DOUBLE)        AS index_value,
  TRY_CAST(last_idx AS DOUBLE)   AS last_index,
  lvl                            AS index_level,
  TRY_CAST(spd AS DOUBLE)        AS speed,
  week_rate,
  TRY_CAST(SPLIT_INDEX(city_center, ',', 0) AS DOUBLE) AS lng,
  TRY_CAST(SPLIT_INDEX(city_center, ',', 1) AS DOUBLE) AS lat
FROM kafka_city_list
CROSS JOIN UNNEST(`responses`[1].`payload`.`data`.`list`)
  AS c(citycode, cityname, idx, last_idx, lvl, spd, week_rate, city_center)
WHERE `job` = 'city_list';

CREATE TABLE city_list_sink (
  cycle_time  TIMESTAMP(3),
  city_code   STRING,
  city_name   STRING,
  index_value DOUBLE,
  last_index  DOUBLE,
  index_level INT,
  speed       DOUBLE,
  week_rate   DOUBLE,
  lng         DOUBLE,
  lat         DOUBLE,
  data_time   TIMESTAMP(3),
  ingest_time TIMESTAMP(3),
  PRIMARY KEY (cycle_time, city_code) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/traffic?useSSL=false&allowPublicKeyRetrieval=true',
  'table-name' = 'rt_city_snapshot',
  'username' = 'root',
  'password' = '<MYSQL_PASSWORD>',
  'sink.buffer-flush.max-rows' = '100',
  'sink.buffer-flush.interval' = '1s'
);

INSERT INTO city_list_sink
SELECT
  cycle_ts,
  citycode,
  COALESCE(cityname, citycode) AS city_name,
  index_value,
  last_index,
  index_level,
  speed,
  week_rate,
  lng,
  lat,
  data_ts,
  ingest_ts
FROM city_list_flat
WHERE citycode IN ('315','224','316','160','317','347','161','346','162','223','348')
  AND cycle_ts IS NOT NULL
  AND index_value IS NOT NULL;
