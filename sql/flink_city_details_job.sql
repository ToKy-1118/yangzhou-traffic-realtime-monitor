-- 城市详情作业：Kafka city_details -> MySQL rt_city_detail_snapshot
-- 一个消息里有 11 个 responses，每个 response 对应一个城市
-- 不做窗口/watermark；按 (cycle_time, city_code) 主键 upsert，保留历史

ADD JAR '/opt/flink/usrlib/flink-sql-connector-kafka-3.1.0-1.18.jar';
ADD JAR '/opt/flink/usrlib/flink-connector-jdbc-3.1.2-1.18.jar';
ADD JAR '/opt/flink/usrlib/mysql-connector-j-8.0.33.jar';

CREATE TABLE kafka_city_details (
  `job`        STRING,
  `cycle_time` STRING,
  `data_time`  STRING,
  cycle_ts AS TO_TIMESTAMP(REPLACE(SUBSTRING(`cycle_time`, 1, 19), 'T', ' ')),
  data_ts  AS TO_TIMESTAMP(REPLACE(SUBSTRING(`data_time`, 1, 19), 'T', ' ')),
  `responses` ARRAY<ROW<
      `service`     STRING,
      `path`        STRING,
      `url`         STRING,
      `params`      ROW<`cityCode` STRING>,
      `http_status` INT,
      `attempts`    INT,
      `payload`     ROW<
          `status` INT,
          `data`   ROW<
              `detail` ROW<
                  `city_name`              STRING,
                  `index`                  STRING,
                  `rank`                   INT,
                  `count`                  INT,
                  `road_network_speed`     STRING,
                  `month_max_yongdu_index` DOUBLE,
                  `month_max_congest_time` STRING
              >
          >
      >
  >>
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-city-detail-v1',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.fail-on-missing-field' = 'false'
);

CREATE TEMPORARY VIEW city_details_flat AS
SELECT
  `job`,
  cycle_ts,
  data_ts,
  params.cityCode                    AS city_code,
  payload.data.detail.city_name      AS city_name,
  TRY_CAST(payload.data.detail.`index` AS DOUBLE) AS index_value,
  payload.data.detail.`rank`         AS rank_no,
  payload.data.detail.`count`        AS total_count,
  TRY_CAST(payload.data.detail.road_network_speed AS DOUBLE) AS road_network_speed,
  payload.data.detail.month_max_yongdu_index AS month_max_index,
  payload.data.detail.month_max_congest_time AS month_max_time
FROM kafka_city_details
CROSS JOIN UNNEST(`responses`)
  AS r(service, path, url, params, http_status, attempts, payload)
WHERE `job` = 'city_details'
  AND (payload.`status` IS NULL OR payload.`status` = 0);

CREATE TABLE city_details_sink (
  cycle_time         TIMESTAMP(3),
  city_code          STRING,
  city_name          STRING,
  index_value        DOUBLE,
  rank_no            INT,
  total_count        INT,
  road_network_speed DOUBLE,
  month_max_index    DOUBLE,
  month_max_time     STRING,
  data_time          TIMESTAMP(3),
  PRIMARY KEY (cycle_time, city_code) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/traffic?useSSL=false&allowPublicKeyRetrieval=true',
  'table-name' = 'rt_city_detail_snapshot',
  'username' = 'root',
  'password' = '<MYSQL_PASSWORD>',
  'sink.buffer-flush.max-rows' = '100',
  'sink.buffer-flush.interval' = '1s'
);

INSERT INTO city_details_sink
SELECT
  cycle_ts,
  city_code,
  city_name,
  index_value,
  rank_no,
  total_count,
  road_network_speed,
  month_max_index,
  month_max_time,
  data_ts
FROM city_details_flat
WHERE city_code IN ('315','224','316','160','317','347','161','346','162','223','348')
  AND cycle_ts IS NOT NULL
  AND index_value IS NOT NULL;
