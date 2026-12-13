"""Phase 4 MVP consumer：消费 traffic.raw，写 MySQL 实时表并刷新 Redis 最新快照。

支持的 job：
  city_list / district_rank_yz / road_rank_yz / area_list_yz
  traffic_road_watch / city_details / weather_yz / predict_yz
未列出的 job（曲线、昨日汇总等）留给离线层，直接跳过。
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import pymysql
import redis
from confluent_kafka import Consumer, KafkaError

CST = timezone(timedelta(hours=8))

JIANGSU_CITY_CODES = {
    "315": "南京",
    "224": "苏州",
    "316": "徐州",
    "160": "镇江",
    "317": "无锡",
    "347": "连云港",
    "161": "南通",
    "346": "扬州",
    "162": "淮安",
    "223": "盐城",
    "348": "常州",
}

YANGZHOU_DISTRICT_CODES = {
    "321002": "广陵",
    "321003": "邗江",
    "321012": "江都",
    "321023": "宝应",
    "321081": "仪征",
    "321084": "高邮",
}

INSERT_CITY_SQL = """
INSERT INTO rt_city_snapshot (
  cycle_time, city_code, city_name, index_value, last_index,
  index_level, speed, week_rate, lng, lat, data_time, ingest_time
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  city_name = VALUES(city_name),
  index_value = VALUES(index_value),
  last_index = VALUES(last_index),
  index_level = VALUES(index_level),
  speed = VALUES(speed),
  week_rate = VALUES(week_rate),
  lng = VALUES(lng),
  lat = VALUES(lat),
  data_time = VALUES(data_time),
  ingest_time = VALUES(ingest_time)
"""

INSERT_DISTRICT_SQL = """
INSERT INTO rt_district_snapshot (
  cycle_time, district_code, district_name, index_value, index_level,
  speed, length_km, center_x, center_y, data_time
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  district_name = VALUES(district_name),
  index_value = VALUES(index_value),
  index_level = VALUES(index_level),
  speed = VALUES(speed),
  length_km = VALUES(length_km),
  center_x = VALUES(center_x),
  center_y = VALUES(center_y),
  data_time = VALUES(data_time)
"""

INSERT_ROAD_SQL = """
INSERT INTO rt_road_snapshot (
  cycle_time, road_seg_id, road_name, index_value, index_level, speed,
  yongdu_length_km, length_km, lng, lat, semantic, data_time
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  road_name = VALUES(road_name),
  index_value = VALUES(index_value),
  index_level = VALUES(index_level),
  speed = VALUES(speed),
  yongdu_length_km = VALUES(yongdu_length_km),
  length_km = VALUES(length_km),
  lng = VALUES(lng),
  lat = VALUES(lat),
  semantic = VALUES(semantic),
  data_time = VALUES(data_time)
"""

INSERT_AREA_SQL = """
INSERT INTO rt_area_snapshot (
  cycle_time, area_id, area_name, district_name, congest_index, avg_speed,
  congest_length_km, congest_ratio, flow_index, flow_ratio, lng, lat, address, data_time
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  area_name = VALUES(area_name),
  district_name = VALUES(district_name),
  congest_index = VALUES(congest_index),
  avg_speed = VALUES(avg_speed),
  congest_length_km = VALUES(congest_length_km),
  congest_ratio = VALUES(congest_ratio),
  flow_index = VALUES(flow_index),
  flow_ratio = VALUES(flow_ratio),
  lng = VALUES(lng),
  lat = VALUES(lat),
  address = VALUES(address),
  data_time = VALUES(data_time)
"""

INSERT_ROAD_STATUS_SQL = """
INSERT INTO rt_road_status (
  cycle_time, road_name, eval_status, status_desc, description, data_time
) VALUES (%s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  eval_status = VALUES(eval_status),
  status_desc = VALUES(status_desc),
  description = VALUES(description),
  data_time = VALUES(data_time)
"""

INSERT_ROAD_SECTION_SQL = """
INSERT INTO rt_road_section (
  cycle_time, road_name, section_desc, status, speed,
  congestion_distance_m, trend
) VALUES (%s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  status = VALUES(status),
  speed = VALUES(speed),
  congestion_distance_m = VALUES(congestion_distance_m),
  trend = VALUES(trend)
"""

INSERT_CITY_DETAIL_SQL = """
INSERT INTO rt_city_detail_snapshot (
  cycle_time, city_code, city_name, index_value, rank_no, total_count,
  road_network_speed, month_max_index, month_max_time, data_time
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  city_name = VALUES(city_name),
  index_value = VALUES(index_value),
  rank_no = VALUES(rank_no),
  total_count = VALUES(total_count),
  road_network_speed = VALUES(road_network_speed),
  month_max_index = VALUES(month_max_index),
  month_max_time = VALUES(month_max_time),
  data_time = VALUES(data_time)
"""

INSERT_WEATHER_SQL = """
INSERT INTO rt_weather_snapshot (
  cycle_time, city, temp_c, weather_desc, data_time
) VALUES (%s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  temp_c = VALUES(temp_c),
  weather_desc = VALUES(weather_desc),
  data_time = VALUES(data_time)
"""

INSERT_PREDICT_SQL = """
INSERT INTO rt_predict_snapshot (
  cycle_time, city, payload_json, data_time
) VALUES (%s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  payload_json = VALUES(payload_json),
  data_time = VALUES(data_time)
"""


# ---------- 通用解析 ----------

def parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is not None:
        dt = dt.astimezone(CST).replace(tzinfo=None)
    return dt


def parse_xy(value: Any) -> tuple[float | None, float | None]:
    if not value:
        return None, None
    parts = str(value).split(",", 1)
    if len(parts) != 2:
        return None, None
    try:
        return float(parts[0]), float(parts[1])
    except ValueError:
        return None, None


def num(value: Any) -> float | None:
    """把源的 '-'、''、None 等占位值统一转为 NULL，避免 DECIMAL 报 1366。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text or text in {"-", "--", "null", "None", "N/A"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def int_num(value: Any) -> int | None:
    number = num(value)
    return None if number is None else int(number)


def first_payload(envelope: dict[str, Any]) -> dict[str, Any]:
    responses = envelope.get("responses") or []
    if not isinstance(responses, list) or not responses:
        return {}
    payload = responses[0].get("payload") or {}
    return payload if isinstance(payload, dict) else {}


def envelope_times(envelope: dict[str, Any], job: str) -> tuple[datetime, datetime, datetime | None]:
    cycle_time = parse_dt(envelope.get("cycle_time"))
    if cycle_time is None:
        raise ValueError(f"{job} 消息缺少 cycle_time")
    data_time = parse_dt(envelope.get("data_time")) or cycle_time
    ingest_time = parse_dt(envelope.get("ingest_time"))
    return cycle_time, data_time, ingest_time


def redis_hash(r: redis.Redis | None, key: str, mapping: dict[str, Any], ttl: int = 3600) -> None:
    if r is None:
        return
    try:
        r.hset(key, mapping={k: "" if v is None else str(v) for k, v in mapping.items()})
        r.expire(key, ttl)
    except Exception as exc:  # Redis 是加速层，失败不阻断 MySQL 主链路
        print(f"Redis 写入失败 {key}: {exc}")


def redis_meta(r: redis.Redis | None, cycle_time: datetime) -> None:
    if r is None:
        return
    try:
        current = r.get("rt:meta:last_update")
        text = cycle_time.strftime("%Y-%m-%dT%H:%M:%S+08:00")
        if not current or str(current) < text:
            r.set("rt:meta:last_update", text, ex=86400)
    except Exception as exc:
        print(f"Redis 写入失败 rt:meta:last_update: {exc}")


# ---------- 各 job handler ----------

def handle_city_list(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, ingest_time = envelope_times(envelope, "city_list")
    payload = first_payload(envelope)
    items = ((payload.get("data") or {}).get("list")) or []
    rows: list[tuple] = []
    redis_rows: list[tuple[str, dict[str, Any]]] = []

    for item in items:
        if not isinstance(item, dict):
            continue
        code = str(item.get("citycode") or "").strip()
        if code not in JIANGSU_CITY_CODES:
            continue
        lng, lat = parse_xy(item.get("city_center"))
        name = str(item.get("cityname") or JIANGSU_CITY_CODES[code])
        index_value = num(item.get("index"))
        last_index = num(item.get("last_index"))
        index_level = int_num(item.get("index_level"))
        speed = num(item.get("speed"))
        week_rate = num(item.get("weekRate"))
        rows.append(
            (
                cycle_time, code, name, index_value, last_index,
                index_level, speed, week_rate,
                lng, lat, data_time, ingest_time,
            )
        )
        redis_rows.append(
            (
                code,
                {
                    "city_name": name,
                    "index": index_value,
                    "last_index": last_index,
                    "index_level": index_level,
                    "speed": speed,
                    "week_rate": week_rate,
                    "lng": lng,
                    "lat": lat,
                    "data_time": envelope.get("data_time"),
                    "cycle_time": envelope.get("cycle_time"),
                },
            )
        )

    if not rows:
        return 0
    with conn.cursor() as cursor:
        cursor.executemany(INSERT_CITY_SQL, rows)
    conn.commit()
    for code, mapping in redis_rows:
        redis_hash(r, f"rt:city:{code}", mapping)
    redis_meta(r, cycle_time)
    return len(rows)


def handle_district_rank_yz(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "district_rank_yz")
    payload = first_payload(envelope)
    items = ((payload.get("data") or {}).get("list")) or []
    rows: list[tuple] = []
    redis_rows: list[tuple[str, dict[str, Any]]] = []

    for item in items:
        if not isinstance(item, dict):
            continue
        code = str(item.get("district_code") or "").strip()
        if code not in YANGZHOU_DISTRICT_CODES:
            continue
        center_x, center_y = parse_xy(item.get("center"))
        name = str(item.get("district_name") or YANGZHOU_DISTRICT_CODES[code])
        index_value = num(item.get("index"))
        index_level = int_num(item.get("index_level"))
        speed = num(item.get("speed"))
        length_km = num(item.get("length"))
        rows.append(
            (
                cycle_time, code, name, index_value, index_level,
                speed, length_km, center_x, center_y, data_time,
            )
        )
        redis_rows.append(
            (
                code,
                {
                    "district_name": name,
                    "index": index_value,
                    "index_level": index_level,
                    "speed": speed,
                    "length_km": length_km,
                    "data_time": envelope.get("data_time"),
                    "cycle_time": envelope.get("cycle_time"),
                },
            )
        )

    if not rows:
        return 0
    with conn.cursor() as cursor:
        cursor.executemany(INSERT_DISTRICT_SQL, rows)
    conn.commit()
    for code, mapping in redis_rows:
        redis_hash(r, f"rt:district:{code}", mapping)
    redis_meta(r, cycle_time)
    return len(rows)


def handle_road_rank_yz(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "road_rank_yz")
    payload = first_payload(envelope)
    items = ((payload.get("data") or {}).get("list")) or []
    rows: list[tuple] = []
    redis_rows: list[tuple[str, dict[str, Any]]] = []

    for item in items:
        if not isinstance(item, dict):
            continue
        seg_id = str(item.get("roadsegid") or "").strip()
        if not seg_id:
            continue
        road_name = str(item.get("roadname") or "").strip() or seg_id
        lng, lat = parse_xy(item.get("location"))
        index_value = num(item.get("index"))
        index_level = int_num(item.get("index_level"))
        speed = num(item.get("speed"))
        yongdu_length = num(item.get("yongdu_length"))
        length_km = num(item.get("length"))
        rows.append(
            (
                cycle_time, seg_id, road_name, index_value, index_level,
                speed, yongdu_length, length_km,
                lng, lat, item.get("semantic"), data_time,
            )
        )
        redis_rows.append(
            (
                road_name,
                {
                    "index": index_value,
                    "index_level": index_level,
                    "speed": speed,
                    "yongdu_length_km": yongdu_length,
                    "length_km": length_km,
                    "semantic": item.get("semantic"),
                    "lng": lng,
                    "lat": lat,
                    "road_seg_id": seg_id,
                    "data_time": envelope.get("data_time"),
                    "cycle_time": envelope.get("cycle_time"),
                },
            )
        )

    if not rows:
        return 0
    with conn.cursor() as cursor:
        cursor.executemany(INSERT_ROAD_SQL, rows)
    conn.commit()
    for road_name, mapping in redis_rows:
        redis_hash(r, f"rt:road:{road_name}", mapping)
    redis_meta(r, cycle_time)
    return len(rows)


def handle_area_list_yz(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "area_list_yz")
    payload = first_payload(envelope)
    items = payload.get("data") or []
    if not isinstance(items, list):
        return 0
    rows: list[tuple] = []
    redis_rows: list[tuple[str, dict[str, Any]]] = []

    for item in items:
        if not isinstance(item, dict):
            continue
        area_id = str(item.get("areaId") or "").strip()
        if not area_id:
            continue
        lng, lat = parse_xy(item.get("centerPoint"))
        name = str(item.get("areaName") or area_id)
        congest_index = num(item.get("congestIndex"))
        avg_speed = num(item.get("avgSpeed"))
        congest_length = num(item.get("congestLength"))
        congest_ratio = num(item.get("congestRatio"))
        flow_index = num(item.get("flowIndex"))
        flow_ratio = num(item.get("flowRatio"))
        rows.append(
            (
                cycle_time, area_id, name, item.get("districtName"),
                congest_index, avg_speed,
                congest_length, congest_ratio,
                flow_index, flow_ratio,
                lng, lat, None, data_time,
            )
        )
        redis_rows.append(
            (
                area_id,
                {
                    "area_name": name,
                    "district_name": item.get("districtName"),
                    "congest_index": congest_index,
                    "avg_speed": avg_speed,
                    "congest_length_km": congest_length,
                    "congest_ratio": congest_ratio,
                    "flow_index": flow_index,
                    "flow_ratio": flow_ratio,
                    "lng": lng,
                    "lat": lat,
                    "data_time": envelope.get("data_time"),
                    "cycle_time": envelope.get("cycle_time"),
                },
            )
        )

    if not rows:
        return 0
    with conn.cursor() as cursor:
        cursor.executemany(INSERT_AREA_SQL, rows)
    conn.commit()
    for area_id, mapping in redis_rows:
        redis_hash(r, f"rt:area:{area_id}", mapping)
    redis_meta(r, cycle_time)
    return len(rows)


def handle_traffic_road_watch(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "traffic_road_watch")
    responses = envelope.get("responses") or []
    status_rows: list[tuple] = []
    section_rows: list[tuple] = []
    redis_rows: list[tuple[str, dict[str, Any]]] = []

    for response in responses:
        if not isinstance(response, dict):
            continue
        payload = response.get("payload") or {}
        params = response.get("params") or {}
        if not isinstance(payload, dict):
            continue
        if payload.get("status") not in (0, "0", None):
            continue

        evaluation = payload.get("evaluation") or {}
        roads = payload.get("road_traffic") or []
        if not isinstance(roads, list) or not roads:
            roads = [{}]

        for road in roads:
            if not isinstance(road, dict):
                road = {}
            road_name = str(road.get("road_name") or params.get("road_name") or "").strip()
            if not road_name:
                continue
            status_rows.append(
                (
                    cycle_time, road_name, int_num(evaluation.get("status")),
                    evaluation.get("status_desc"), payload.get("description"), data_time,
                )
            )
            redis_rows.append(
                (
                    road_name,
                    {
                        "eval_status": evaluation.get("status"),
                        "status_desc": evaluation.get("status_desc"),
                        "description": payload.get("description"),
                        "data_time": envelope.get("data_time"),
                        "cycle_time": envelope.get("cycle_time"),
                    },
                )
            )

            for section in road.get("congestion_sections") or []:
                if not isinstance(section, dict):
                    continue
                section_desc = str(section.get("section_desc") or "").strip()
                if not section_desc:
                    continue
                section_rows.append(
                    (
                        cycle_time, road_name, section_desc, int_num(section.get("status")),
                        num(section.get("speed")), int_num(section.get("congestion_distance")),
                        section.get("congestion_trend"),
                    )
                )

    with conn.cursor() as cursor:
        if status_rows:
            cursor.executemany(INSERT_ROAD_STATUS_SQL, status_rows)
        if section_rows:
            cursor.executemany(INSERT_ROAD_SECTION_SQL, section_rows)
    conn.commit()
    for road_name, mapping in redis_rows:
        redis_hash(r, f"rt:road:status:{road_name}", mapping)
    redis_meta(r, cycle_time)
    return len(status_rows)


def handle_city_details(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "city_details")
    responses = envelope.get("responses") or []
    rows: list[tuple] = []

    for response in responses:
        if not isinstance(response, dict):
            continue
        payload = response.get("payload") or {}
        params = response.get("params") or {}
        if not isinstance(payload, dict) or payload.get("status") not in (0, "0", None):
            continue
        data = payload.get("data") or {}
        detail = data.get("detail") or {}
        city_code = str(params.get("cityCode") or "").strip()
        if not city_code or not isinstance(detail, dict):
            continue
        rows.append(
            (
                cycle_time, city_code, detail.get("city_name"), num(detail.get("index")),
                int_num(detail.get("rank")), int_num(detail.get("count")),
                num(detail.get("road_network_speed")),
                num(detail.get("month_max_yongdu_index")), detail.get("month_max_congest_time"),
                data_time,
            )
        )

    if not rows:
        return 0
    with conn.cursor() as cursor:
        cursor.executemany(INSERT_CITY_DETAIL_SQL, rows)
    conn.commit()
    redis_meta(r, cycle_time)
    return len(rows)


def handle_weather_yz(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "weather_yz")
    payload = first_payload(envelope)
    data = payload.get("data") or {}
    if not isinstance(data, dict) or not data:
        return 0
    city = str(data.get("city") or "扬州")
    row = (cycle_time, city, data.get("currentTemp"), data.get("currentDesc"), data_time)
    with conn.cursor() as cursor:
        cursor.execute(INSERT_WEATHER_SQL, row)
    conn.commit()
    redis_hash(
        r,
        f"rt:weather:{city}",
        {
            "temp": data.get("currentTemp"),
            "desc": data.get("currentDesc"),
            "current_time_text": data.get("currentTime"),
            "data_time": envelope.get("data_time"),
            "cycle_time": envelope.get("cycle_time"),
        },
    )
    redis_meta(r, cycle_time)
    return 1


def handle_predict_yz(envelope: dict[str, Any], conn: pymysql.Connection, r: redis.Redis | None) -> int:
    cycle_time, data_time, _ = envelope_times(envelope, "predict_yz")
    payload = first_payload(envelope)
    data = payload.get("data") or {}
    if not isinstance(data, dict) or not data:
        return 0
    city = "扬州"
    payload_json = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    with conn.cursor() as cursor:
        cursor.execute(INSERT_PREDICT_SQL, (cycle_time, city, payload_json, data_time))
    conn.commit()
    redis_hash(
        r,
        f"rt:predict:{city}",
        {
            "data_time": envelope.get("data_time"),
            "cycle_time": envelope.get("cycle_time"),
            "by_hour": json.dumps(data.get("by_hour"), ensure_ascii=False),
        },
    )
    redis_meta(r, cycle_time)
    return 1


Handler = Callable[[dict[str, Any], pymysql.Connection, "redis.Redis | None"], int]

HANDLERS: dict[str, Handler] = {
    # 以下 4 类已迁移到 Flink，consumer 不再重复写：
    #   city_list / road_rank_yz / area_list_yz / city_details
    # 对应 Flink SQL 在 ~/traffic/flink/lib/flink_*_job.sql
    "district_rank_yz": handle_district_rank_yz,
    "traffic_road_watch": handle_traffic_road_watch,
    "weather_yz": handle_weather_yz,
    "predict_yz": handle_predict_yz,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 4 MVP consumer：traffic.raw -> MySQL/Redis")
    parser.add_argument("--group", default="traffic-mvp-v1", help="Kafka consumer group")
    parser.add_argument("--once", action="store_true", help="处理一条已支持的消息后退出")
    parser.add_argument("--max-messages", type=int, default=0, help="处理 N 条已支持消息后退出，0 表示常驻")
    parser.add_argument("--timeout", type=float, default=60.0, help="等待消息的总秒数")
    parser.add_argument("--bootstrap", default="", help="Kafka bootstrap servers，默认 VM_IP:9092")
    parser.add_argument("--no-redis", action="store_true", help="只写 MySQL，不连接 Redis")
    args = parser.parse_args()

    limit = 1 if args.once else args.max_messages

    password = os.getenv("MYSQL_ROOT_PASSWORD")
    if not password:
        raise SystemExit("缺少环境变量 MYSQL_ROOT_PASSWORD，请先 source ~/traffic/.env")

    bootstrap = args.bootstrap or f"{os.getenv('VM_IP', '127.0.0.1')}:9092"
    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "traffic"),
        charset="utf8mb4",
        autocommit=False,
    )

    r: redis.Redis | None = None
    if not args.no_redis:
        try:
            r = redis.Redis(
                host=os.getenv("REDIS_HOST", "127.0.0.1"),
                port=int(os.getenv("REDIS_PORT", "6379")),
                decode_responses=True,
            )
            r.ping()
        except Exception as exc:
            print(f"Redis 不可用，仅写 MySQL：{exc}")
            r = None

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
            "session.timeout.ms": 45000,
        }
    )
    consumer.subscribe(["traffic.raw"])
    print(f"consumer 启动：group={args.group} bootstrap={bootstrap} limit={limit or 'unlimited'}")

    processed = 0
    skipped = 0
    deadline = time.time() + args.timeout
    try:
        while time.time() < deadline:
            if limit and processed >= limit:
                break
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Kafka error: {msg.error()}")
                continue

            try:
                envelope = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                print(f"跳过非 JSON 消息 offset={msg.offset()}")
                skipped += 1
                continue
            if not isinstance(envelope, dict):
                continue

            job = str(envelope.get("job") or "")
            handler = HANDLERS.get(job)
            if handler is None:
                print(f"暂不处理 job={job} offset={msg.offset()}")
                skipped += 1
                continue

            try:
                count = handler(envelope, conn, r)
                consumer.commit(message=msg, asynchronous=False)
                print(
                    f"processed job={job} offset={msg.offset()} "
                    f"cycle_time={envelope.get('cycle_time')} rows={count}"
                )
                processed += 1
            except Exception:
                conn.rollback()
                print(f"处理失败 job={job} offset={msg.offset()}")
                raise
    finally:
        consumer.close()
        conn.close()

    print(f"结束：processed={processed} skipped={skipped}")
    if limit and processed == 0:
        raise SystemExit(f"{args.timeout}s 内没有处理到任何已支持的消息")


if __name__ == "__main__":
    main()
