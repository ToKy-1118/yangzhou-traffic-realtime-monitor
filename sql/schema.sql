-- 江苏省 / 扬州市交通拥堵监测：实时层最小核心表
-- 字符集统一 utf8mb4；快照表主键均为 (cycle_time, 实体键)

CREATE DATABASE IF NOT EXISTS traffic
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE traffic;

CREATE TABLE IF NOT EXISTS rt_city_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  city_code VARCHAR(8) NOT NULL,
  city_name VARCHAR(32) NOT NULL,
  index_value DECIMAL(6,3) NULL,
  last_index DECIMAL(6,3) NULL,
  index_level TINYINT NULL,
  speed DECIMAL(6,2) NULL,
  week_rate DECIMAL(8,4) NULL,
  lng DECIMAL(10,6) NULL,
  lat DECIMAL(10,6) NULL,
  data_time DATETIME(3) NULL,
  ingest_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, city_code),
  KEY idx_city_time (city_code, cycle_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_district_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  district_code VARCHAR(8) NOT NULL,
  district_name VARCHAR(32) NOT NULL,
  index_value DECIMAL(6,3) NULL,
  index_level TINYINT NULL,
  speed DECIMAL(6,2) NULL,
  length_km DECIMAL(8,3) NULL,
  center_x DECIMAL(14,2) NULL,
  center_y DECIMAL(14,2) NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, district_code),
  KEY idx_district_time (district_code, cycle_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_road_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  road_seg_id VARCHAR(64) NOT NULL,
  road_name VARCHAR(64) NOT NULL,
  index_value DECIMAL(6,3) NULL,
  index_level TINYINT NULL,
  speed DECIMAL(6,2) NULL,
  yongdu_length_km DECIMAL(8,3) NULL,
  length_km DECIMAL(8,3) NULL,
  lng DECIMAL(10,6) NULL,
  lat DECIMAL(10,6) NULL,
  semantic VARCHAR(255) NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, road_seg_id),
  KEY idx_road_time (road_name, cycle_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_area_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  area_id VARCHAR(32) NOT NULL,
  area_name VARCHAR(64) NOT NULL,
  district_name VARCHAR(32) NULL,
  congest_index DECIMAL(8,3) NULL,
  avg_speed DECIMAL(6,2) NULL,
  congest_length_km DECIMAL(8,3) NULL,
  congest_ratio DECIMAL(8,4) NULL,
  flow_index DECIMAL(8,3) NULL,
  flow_ratio DECIMAL(8,4) NULL,
  lng DECIMAL(10,6) NULL,
  lat DECIMAL(10,6) NULL,
  address VARCHAR(255) NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, area_id),
  KEY idx_area_time (area_id, cycle_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_road_status (
  cycle_time DATETIME(3) NOT NULL,
  road_name VARCHAR(64) NOT NULL,
  eval_status TINYINT NULL,
  status_desc VARCHAR(64) NULL,
  description VARCHAR(255) NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, road_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_road_section (
  cycle_time DATETIME(3) NOT NULL,
  road_name VARCHAR(64) NOT NULL,
  section_desc VARCHAR(255) NOT NULL,
  status TINYINT NULL,
  speed DECIMAL(6,2) NULL,
  congestion_distance_m INT NULL,
  trend VARCHAR(32) NULL,
  PRIMARY KEY (cycle_time, road_name, section_desc)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_city_detail_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  city_code VARCHAR(8) NOT NULL,
  city_name VARCHAR(32) NULL,
  index_value DECIMAL(6,3) NULL,
  rank_no INT NULL,
  total_count INT NULL,
  road_network_speed DECIMAL(6,2) NULL,
  month_max_index DECIMAL(8,3) NULL,
  month_max_time VARCHAR(32) NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, city_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_weather_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  city VARCHAR(32) NOT NULL,
  temp_c VARCHAR(16) NULL,
  weather_desc VARCHAR(32) NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, city)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rt_predict_snapshot (
  cycle_time DATETIME(3) NOT NULL,
  city VARCHAR(32) NOT NULL,
  payload_json JSON NOT NULL,
  data_time DATETIME(3) NULL,
  PRIMARY KEY (cycle_time, city)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS alert_event (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  alert_time DATETIME(3) NOT NULL,        -- 首次触发周期，写入后不再更新
  last_seen DATETIME(3) NOT NULL,         -- 最后一次仍满足条件的周期
  level VARCHAR(8) NOT NULL,              -- 当前等级
  entity_type VARCHAR(16) NOT NULL,
  entity_id VARCHAR(64) NOT NULL,
  metric VARCHAR(32) NOT NULL,
  value DECIMAL(10,3) NULL,               -- 当前值
  peak_value DECIMAL(10,3) NOT NULL,      -- 事件期间最大值，只增不减
  threshold_value DECIMAL(10,3) NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'active',
  recovered_at DATETIME(3) NULL,
  detail VARCHAR(255) NULL,
  KEY idx_alert_active (metric, status, entity_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS dqc_error (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  cycle_time DATETIME(3) NULL,
  job VARCHAR(64) NULL,
  error_type VARCHAR(32) NULL,
  detail TEXT NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
