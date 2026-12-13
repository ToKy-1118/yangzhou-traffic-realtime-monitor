-- Flink 区县实时最新值表：每个区县只保留一行，收到新消息就覆盖
CREATE TABLE IF NOT EXISTS traffic.rt_district_latest (
  district_code VARCHAR(16) NOT NULL COMMENT '区县编码',
  district_name VARCHAR(32) NOT NULL COMMENT '区县名称',
  index_value   DOUBLE DEFAULT NULL COMMENT '最新拥堵指数',
  max_index     DOUBLE DEFAULT NULL COMMENT '同批次峰值指数',
  avg_speed     DOUBLE DEFAULT NULL COMMENT '最新平均速度 km/h',
  sample_count  BIGINT DEFAULT 1 COMMENT '样本数',
  index_level   INT DEFAULT NULL COMMENT '拥堵等级 1-4',
  cycle_time    DATETIME(3) DEFAULT NULL COMMENT '采集周期',
  data_time     DATETIME(3) DEFAULT NULL COMMENT '百度数据时间',
  updated_at    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '写入/更新时间（MySQL 存 UTC，API 按 +08:00 读）',
  PRIMARY KEY (district_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='扬州区县实时拥堵指数（Flink 最新值）';
