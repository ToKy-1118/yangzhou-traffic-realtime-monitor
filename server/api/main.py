"""Phase 5：FastAPI 数据出口层。

职责只有三件事：
1. 把浏览器看不懂的 SQL，封装成几个固定的 URL（接口）；
2. 把 MySQL 的 DECIMAL / DATETIME 转成 JSON 能表达的数字和字符串；
3. 把"最新一版数据"和"数据延迟多少分钟"一起返回，供大屏直接渲染。

它不存数据，也不做计算，所有值都来自 Phase 4 写入的 MySQL / Redis。
"""

from __future__ import annotations

import json
import os
import socket
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

import pymysql
import redis
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pymysql.cursors import DictCursor

# ---------------------------------------------------------------------------
# 配置：全部从环境变量读，密码不写进代码（启动前 source .env）
# ---------------------------------------------------------------------------

CST = timezone(timedelta(hours=8))          # 数据都是北京时间，明确带上时区
BASE_DIR = Path(__file__).resolve().parent   # server/api 目录
STATIC_DIR = BASE_DIR / "static"

# 大屏是扬州专题：预警只展示扬州相关事件，其他城市的告警不进入这个页面
FOCUS_CITY_CODE = os.getenv("FOCUS_CITY_CODE", "346")   # 346 = 扬州
FOCUS_CITY_NAME = os.getenv("FOCUS_CITY_NAME", "扬州")

DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER", "root"),
    "password": os.getenv("MYSQL_ROOT_PASSWORD", ""),
    "database": os.getenv("MYSQL_DATABASE", "traffic"),
    "charset": "utf8mb4",
    "cursorclass": DictCursor,
    "autocommit": True,
    # MySQL 容器默认 UTC；统一把会话时区设成北京时间，
    # 这样 NOW()/TIMESTAMP 列与库里的北京时间 DATETIME 口径一致。
    "init_command": "SET time_zone='+08:00'",
}

REDIS_CONFIG = {
    "host": os.getenv("REDIS_HOST", "127.0.0.1"),
    "port": int(os.getenv("REDIS_PORT", "6379")),
    "db": int(os.getenv("REDIS_DB", "0")),
    "decode_responses": True,
    "socket_timeout": 2,
}

KAFKA_HOST = os.getenv("KAFKA_HOST", "127.0.0.1")
KAFKA_PORT = int(os.getenv("KAFKA_PORT", "9092"))

# 百度拥堵指数的等级口径，前端直接显示中文，不用自己再判断
LEVEL_TEXT = {1: "畅通", 2: "缓行", 3: "拥堵", 4: "严重拥堵"}


# ---------------------------------------------------------------------------
# 小工具：连接、类型转换
# ---------------------------------------------------------------------------


@contextmanager
def db() -> Iterator[pymysql.connections.Connection]:
    """每次请求开一个连接，用完立刻关。

    MVP 阶段这样最省心：不会出现连接被上一个请求弄脏、也不会长期占用。
    以后并发上来，再换成连接池。
    """
    conn = pymysql.connect(**DB_CONFIG)
    try:
        yield conn
    finally:
        conn.close()


def redis_client() -> redis.Redis:
    return redis.Redis(**REDIS_CONFIG)


def iso(value: Any) -> str | None:
    """数据库里的 DATETIME 是"没有时区"的，按北京时间补上 +08:00。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=CST).isoformat()
    return str(value)


def norm(value: Any) -> Any:
    """把 MySQL 的类型转成 JSON 能序列化的类型。

    DECIMAL 不转的话，json.dumps 会直接报错——这是新手最容易踩的坑之一。
    """
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "ignore")
    return value


def norm_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {key: norm(value) for key, value in row.items()}


def query_all(sql: str, args: tuple | None = None) -> list[dict[str, Any]]:
    with db() as conn, conn.cursor() as cursor:
        cursor.execute(sql, args or ())
        return [norm_row(item) for item in cursor.fetchall()]  # type: ignore[misc]


def query_one(sql: str, args: tuple | None = None) -> dict[str, Any] | None:
    with db() as conn, conn.cursor() as cursor:
        cursor.execute(sql, args or ())
        return norm_row(cursor.fetchone())


def latest_cycle(table: str) -> datetime | None:
    """取某张表最新一批数据的采集周期。

    注意两点：
    1. 这里刻意不走 norm()，要保留原始 datetime 对象——后面拿它当 SQL 参数比较，
       如果转成 "2026-11-26T13:40:00+08:00" 这种带 T 和时区的字符串，MySQL 认不出来。
    2. 不同 job 的到达时间不一样，所以每张表各取各的最大周期，不能拿一个全局时间硬套。
    """
    with db() as conn, conn.cursor() as cursor:
        cursor.execute(f"SELECT MAX(cycle_time) AS c FROM {table}")
        row = cursor.fetchone()
    return row["c"] if row and row["c"] else None  # type: ignore[return-value]


def latest_rows(table: str, order_by: str = "1") -> list[dict[str, Any]]:
    cycle = latest_cycle(table)
    if cycle is None:
        return []
    return query_all(f"SELECT * FROM {table} WHERE cycle_time=%s ORDER BY {order_by}", (cycle,))


def delay_minutes(last_update: str | None) -> int | None:
    """数据延迟 = 现在 - 最新一条数据的业务时间。大屏用它提示"数据是否新鲜"。"""
    if not last_update:
        return None
    try:
        moment = datetime.fromisoformat(last_update)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    return max(0, int((datetime.now(CST) - moment).total_seconds() // 60))


def with_level(rows: list[dict[str, Any]], field: str = "index_level") -> list[dict[str, Any]]:
    for row in rows:
        level = row.get(field)
        row["level_text"] = LEVEL_TEXT.get(level, "未知") if level is not None else "无数据"
    return rows


# ---------------------------------------------------------------------------
# FastAPI 应用
# ---------------------------------------------------------------------------

app = FastAPI(
    title="江苏 / 扬州交通拥堵监测 API",
    description="Phase 5 数据出口层：为 ECharts 大屏提供实时快照与趋势查询。",
    version="0.5.0",
)

# 开发期允许任意来源访问，方便直接用浏览器 / 本地 HTML 调试
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", include_in_schema=False)
def index():
    """有前端页面就返回页面，没有就先给一份接口目录，避免打开是 404。"""
    page = STATIC_DIR / "index.html"
    if page.exists():
        return FileResponse(page)
    return {
        "name": "江苏 / 扬州交通拥堵监测 API",
        "docs": "/docs",
        "endpoints": [
            "/api/health",
            "/api/dashboard",
            "/api/city/{code}",
            "/api/trend?code=346&hours=24",
            "/api/roads",
            "/api/alerts",
        ],
    }


@app.get("/api/health")
def health() -> dict[str, Any]:
    """给运维和联调用的自检：三个依赖分别通不通，各表有多少行。"""
    checks: dict[str, Any] = {}

    try:
        with db() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT 1 AS ok")
            cursor.fetchone()
        checks["mysql"] = "ok"
    except Exception as exc:  # noqa: BLE001 - 自检要把原因原样带出来
        checks["mysql"] = f"error: {exc}"

    try:
        checks["redis"] = "ok" if redis_client().ping() else "error: no pong"
    except Exception as exc:  # noqa: BLE001
        checks["redis"] = f"error: {exc}"

    try:
        with socket.create_connection((KAFKA_HOST, KAFKA_PORT), timeout=1):
            checks["kafka"] = "ok"
    except Exception as exc:  # noqa: BLE001
        checks["kafka"] = f"error: {exc}"

    counts: dict[str, int] = {}
    for table in (
        "rt_city_snapshot", "rt_district_snapshot", "rt_road_snapshot",
        "rt_area_snapshot", "rt_road_status", "rt_city_detail_snapshot",
        "rt_weather_snapshot", "rt_predict_snapshot",
    ):
        try:
            row = query_one(f"SELECT COUNT(*) AS n FROM {table}")
            counts[table] = int(row["n"]) if row else 0
        except Exception:  # noqa: BLE001
            counts[table] = -1

    healthy = all(value == "ok" for value in checks.values())
    return {
        "status": "ok" if healthy else "degraded",
        "checks": checks,
        "counts": counts,
        "server_time": datetime.now(CST).isoformat(),
    }


@app.get("/api/dashboard")
def dashboard() -> dict[str, Any]:
    """大屏首屏专用：一个请求拿全部，避免前端并发打 9 个接口。

    返回顺序按"地图 → 排行 → 列表 → 天气 → 预测"排，前端照着渲染即可。
    """
    cities = with_level(sorted(latest_rows("rt_city_snapshot", "index_value DESC"), key=lambda r: r["index_value"] or 0, reverse=True))
    districts = with_level(latest_rows("rt_district_snapshot", "index_value DESC"))
    roads = with_level(latest_rows("rt_road_snapshot", "index_value DESC"))
    areas = sorted(latest_rows("rt_area_snapshot", "congest_index DESC"), key=lambda r: r["congest_index"] or 0, reverse=True)

    statuses = latest_rows("rt_road_status", "road_name")
    sections = latest_rows("rt_road_section", "road_name")
    section_map: dict[str, list[dict[str, Any]]] = {}
    for section in sections:
        section_map.setdefault(section["road_name"], []).append(section)
    for status in statuses:
        status["sections"] = section_map.get(status["road_name"], [])

    details = {row["city_code"]: row for row in latest_rows("rt_city_detail_snapshot", "city_code")}
    for city in cities:
        detail = details.get(city["city_code"]) or {}
        city["rank_no"] = detail.get("rank_no")
        city["total_count"] = detail.get("total_count")
        city["month_max_index"] = detail.get("month_max_index")

    weather_rows = latest_rows("rt_weather_snapshot", "cycle_time DESC")
    weather = weather_rows[0] if weather_rows else None

    predict_rows = latest_rows("rt_predict_snapshot", "cycle_time DESC")
    predict = None
    if predict_rows:
        raw = predict_rows[0]
        payload = raw.get("payload_json")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except json.JSONDecodeError:
                payload = None
        predict = {
            "city": raw.get("city"),
            "cycle_time": raw.get("cycle_time"),
            "data_time": raw.get("data_time"),
            "by_hour": (payload or {}).get("by_hour"),
            "by_day": (payload or {}).get("by_day"),
            "future_six_day_peak": (payload or {}).get("future_six_day_peak"),
        }

    # 最新业务时间取各表最大周期的最大值。
    # 不再依赖 Redis 的 rt:meta:last_update：Flink 直接写 MySQL 后，
    # 这样即使 Python consumer 停掉，右上角时间也不会冻在旧值。
    cycles = [value for value in (
        latest_cycle("rt_city_snapshot"), latest_cycle("rt_road_status"),
        latest_cycle("rt_area_snapshot"), latest_cycle("rt_predict_snapshot"),
    ) if value]
    data_time = max(cycles) if cycles else None
    last_update = iso(data_time) if data_time else None

    avg_index = None
    if cities:
        values = [c["index_value"] for c in cities if c["index_value"] is not None]
        avg_index = round(sum(values) / len(values), 3) if values else None

    worst_district = districts[0] if districts else None

    return {
        "server_time": datetime.now(CST).isoformat(),
        "data_time": iso(data_time),
        "last_update": last_update,
        "delay_minutes": delay_minutes(last_update),
        "summary": {
            "city_count": len(cities),
            "avg_index": avg_index,
            "congested_cities": sum(1 for c in cities if (c["index_level"] or 0) >= 2),
            "worst_city": cities[0]["city_name"] if cities else None,
            "focus_city": FOCUS_CITY_NAME,
            "worst_district": {
                "district_name": worst_district.get("district_name"),
                "index_value": worst_district.get("index_value"),
                "level_text": worst_district.get("level_text"),
            } if worst_district else None,
            "congested_districts": sum(1 for d in districts if (d["index_level"] or 0) >= 2),
            "district_count": len(districts),
        },
        "cities": cities,
        "districts": districts,
        "roads": roads,
        "areas": areas,
        "road_status": statuses,
        "weather": weather,
        "predict": predict,
    }


@app.get("/api/city/{code}")
def city_detail(code: str, hours: int = Query(24, ge=1, le=168)) -> dict[str, Any]:
    """单个城市的详情：最新快照 + 全国排名 + 最近 N 小时趋势。"""
    snapshot = query_one(
        "SELECT * FROM rt_city_snapshot WHERE city_code=%s ORDER BY cycle_time DESC LIMIT 1", (code,)
    )
    if snapshot is None:
        raise HTTPException(status_code=404, detail=f"城市 {code} 没有数据")

    detail = query_one(
        "SELECT * FROM rt_city_detail_snapshot WHERE city_code=%s ORDER BY cycle_time DESC LIMIT 1", (code,)
    )
    # 时间窗锚定"最新一批数据"，而不是 NOW()：
    # 采集器暂停几天再回看时，NOW() - 24h 会把所有历史数据都排除掉，图上就空了。
    anchor = latest_cycle("rt_city_snapshot")
    trend = query_all(
        """SELECT cycle_time, index_value, index_level, speed
           FROM rt_city_snapshot
           WHERE city_code=%s AND cycle_time >= DATE_SUB(%s, INTERVAL %s HOUR)
           ORDER BY cycle_time""",
        (code, anchor, hours),
    ) if anchor else []
    return {"snapshot": snapshot, "detail": detail, "trend": trend}


@app.get("/api/trend")
def trend(
    code: str = Query(..., description="实体键，如城市 346、区县 321003、道路名、区域 ID"),
    entity: str = Query("city", pattern="^(city|district|road|area)$"),
    hours: int = Query(24, ge=1, le=168),
) -> dict[str, Any]:
    """通用趋势查询：同一套接口同时服务城市 / 区县 / 道路 / 区域四条曲线。"""
    mapping = {
        "city": ("rt_city_snapshot", "city_code", "index_value"),
        "district": ("rt_district_snapshot", "district_code", "index_value"),
        "road": ("rt_road_snapshot", "road_name", "index_value"),
        "area": ("rt_area_snapshot", "area_id", "congest_index"),
    }
    table, key_column, value_column = mapping[entity]
    anchor = latest_cycle(table)
    if anchor is None:
        raise HTTPException(status_code=404, detail=f"{table} 还没有任何数据")
    rows = query_all(
        f"""SELECT cycle_time, {value_column} AS value
            FROM {table}
            WHERE {key_column}=%s AND cycle_time >= DATE_SUB(%s, INTERVAL %s HOUR)
            ORDER BY cycle_time""",
        (code, anchor, hours),
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"{entity} {code} 在最近 {hours} 小时没有数据")
    return {"entity": entity, "code": code, "hours": hours, "points": rows}


@app.get("/api/roads")
def roads() -> dict[str, Any]:
    """重点关注道路：评价状态 + 拥堵路段明细（大屏右侧列表用）。"""
    statuses = latest_rows("rt_road_status", "road_name")
    sections = latest_rows("rt_road_section", "road_name")
    grouped: dict[str, list[dict[str, Any]]] = {}
    for section in sections:
        grouped.setdefault(section["road_name"], []).append(section)
    for status in statuses:
        status["sections"] = grouped.get(status["road_name"], [])
    return {"count": len(statuses), "roads": statuses}


@app.get("/api/district_flink")
def district_flink() -> dict[str, Any]:
    """Flink 5 分钟窗口算出的扬州区县拥堵指数，大屏左侧面板专用。

    和 /api/dashboard 的区别：这张表不是 Python consumer 写的，
    而是 Flink 作业直接写 MySQL，所以单独开接口，避免两套链路口径混在一起。
    """
    # 这里刻意不用 query_one：它会把 datetime 转成 ISO 字符串，
    # 再拿去和 DATETIME 列比较会受时区写法影响。保留原始 datetime 最稳。
    with db() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT MAX(window_start) AS c FROM rt_district_flink_5m")
        row = cursor.fetchone()
    window_start = row["c"] if row and row["c"] else None
    if window_start is None:
        return {"window_start": None, "window_end": None, "count": 0, "districts": []}

    rows = query_all(
        """SELECT district_code, district_name, avg_index, max_index,
                  avg_speed, sample_count, window_start, window_end
           FROM rt_district_flink_5m
           WHERE window_start = %s
           ORDER BY avg_index DESC""",
        (window_start,),
    )
    return {
        "window_start": iso(window_start),
        "window_end": rows[0].get("window_end") if rows else None,
        "count": len(rows),
        "districts": rows,
    }


@app.get("/api/district_latest")
def district_latest() -> dict[str, Any]:
    """Flink 实时最新值：不做窗口，每条区县消息直接按 district_code 覆盖。

    大屏只看当前状态时用这个接口；5 分钟窗口表保留给历史/趋势。
    """
    rows = query_all(
        """SELECT district_code, district_name, index_value, max_index,
                  avg_speed, sample_count, index_level, cycle_time, data_time, updated_at
           FROM rt_district_latest
           ORDER BY index_value DESC"""
    )
    meta = query_one(
        """SELECT MAX(cycle_time) AS cycle_time,
                  MAX(data_time) AS data_time,
                  MAX(updated_at) AS updated_at
           FROM rt_district_latest"""
    ) or {}
    return {
        "source": "flink_latest",
        "cycle_time": meta.get("cycle_time"),
        "data_time": meta.get("data_time"),
        "updated_at": meta.get("updated_at"),
        "count": len(rows),
        "districts": rows,
    }


@app.get("/api/alerts")
def alerts(limit: int = Query(50, ge=1, le=500)) -> dict[str, Any]:
    """预警事件列表。Phase 8 之前这张表是空的，接口先留着，前端不用改结构。

    排序规则：仍活跃的排前面，其次按时间倒序。
    否则一堆历史"已恢复"会把当前正在发生的告警挤出大屏可视区域。
    """
    rows = query_all(
        """SELECT *,
                  TIMESTAMPDIFF(MINUTE, alert_time, last_seen) AS duration_minutes
           FROM alert_event
           WHERE NOT (entity_type='city' AND entity_id <> %s)
           ORDER BY (status='active') DESC, alert_time DESC, id DESC
           LIMIT %s""",
        (FOCUS_CITY_CODE, limit),
    )
    active = sum(1 for row in rows if row.get("status") == "active")
    return {"count": len(rows), "active": active, "alerts": rows}
