-- 区县实时最新值作业：Kafka -> Flink -> MySQL rt_district_latest
-- 不做窗口、不做 watermark：每条消息解析后直接按 district_code 覆盖
-- 注意：Kafka group 必须和 5 分钟窗口作业不同，否则会抢同一个分区

ADD JAR '/opt/flink/usrlib/flink-sql-connector-kafka-3.1.0-1.18.jar';
ADD JAR '/opt/flink/usrlib/flink-connector-jdbc-3.1.2-1.18.jar';
ADD JAR '/opt/flink/usrlib/mysql-connector-j-8.0.33.jar';

CREATE TABLE kafka_district_latest (
  `job`        STRING,
  `cycle_time` STRING,
  `data_time`  STRING,
  cycle_ts AS TO_TIMESTAMP(REPLACE(SUBSTRING(`cycle_time`, 1, 19), 'T', ' ')),
  data_ts  AS TO_TIMESTAMP(REPLACE(SUBSTRING(`data_time`, 1, 19), 'T', ' ')),
  `responses` ARRAY<ROW<
      `payload` ROW<
          `data` ROW<
              `list` ARRAY<ROW<
                  `district_code` STRING,
                  `district_name` STRING,
                  `index` STRING,
                  `speed` STRING,
                  `index_level` INT
              >>
          >
      >
  >>
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-district-latest-v1',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.fail-on-missing-field' = 'false'
);

CREATE TEMPORARY VIEW district_latest_flat AS
SELECT
  `job`,
  cycle_ts,
  data_ts,
  district_code,
  district_name,
  TRY_CAST(idx AS DOUBLE) AS index_value,
  TRY_CAST(spd AS DOUBLE) AS speed_value,
  lvl AS index_level
FROM kafka_district_latest
CROSS JOIN UNNEST(`responses`[1].`payload`.`data`.`list`) AS d(district_code, district_name, idx, spd, lvl);

CREATE TABLE district_latest_sink (
  district_code STRING,
  district_name STRING,
  index_value   DOUBLE,
  max_index     DOUBLE,
  avg_speed     DOUBLE,
  sample_count  BIGINT,
  index_level   INT,
  cycle_time    TIMESTAMP(3),
  data_time     TIMESTAMP(3),
  PRIMARY KEY (district_code) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/traffic?useSSL=false&allowPublicKeyRetrieval=true',
  'table-name' = 'rt_district_latest',
  'username' = 'root',
  'password' = '<MYSQL_PASSWORD>',
  'sink.buffer-flush.max-rows' = '10',
  'sink.buffer-flush.interval' = '1s'
);

INSERT INTO district_latest_sink
SELECT
  district_code,
  district_name,
  index_value,
  index_value AS max_index,
  speed_value AS avg_speed,
  1 AS sample_count,
  index_level,
  cycle_ts,
  data_ts
FROM district_latest_flat
WHERE `job` = 'district_rank_yz'
  AND district_code IS NOT NULL
  AND index_value IS NOT NULL;
