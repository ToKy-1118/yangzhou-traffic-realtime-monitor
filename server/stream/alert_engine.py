"""Phase 8：交通拥堵预警规则引擎。

它不采集、不消费 Kafka，只做一件事：
    读 MySQL 里最新的（或指定的）一个周期，按规则判断，把结果写进 alert_event。

为什么要独立成一个进程，而不是塞进 consumer：
1. 可以回溯历史周期（--at），方便验证规则，不用等线上真的堵；
2. 以后接定时任务 / systemd 都行，不影响主链路；
3. 规则和"数据搬运"解耦，换 Flink 时这套规则可以照搬。

用法：
    python alert_engine.py                      # 按各表最新周期评估一次
    python alert_engine.py --at "2026-12-02 09:10:00"   # 回溯指定周期（测试用）
    python alert_engine.py --loop --interval 60 # 常驻，每分钟评估一次
    python alert_engine.py --dry-run            # 只打印，不写库
"""

from __future__ import annotations

import argparse
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import pymysql
from pymysql.cursors import DictCursor

CST = timezone(timedelta(hours=8))

# ---------------------------------------------------------------------------
# 阈值集中在这里改，不用动逻辑代码
# ---------------------------------------------------------------------------

THRESHOLDS = {
    # 城市拥堵指数（百度口径：1 畅通 / 2 缓行 / 3 拥堵 / 4 严重拥堵）
    "city_warning": 1.50,        # ≥ 1.50 记一条 warning
    "city_critical": 1.80,       # ≥ 1.80 升级为 critical
    # 重点区域拥堵指数
    "area_warning": 3.00,
    "area_critical": 5.00,
    # 道路：连续 N 个周期处于"拥堵"才报，避免一辆车造成的瞬时波动
    "road_persist_cycles": 3,
    "road_status_warning": 3,    # eval_status ≥ 3 视为拥堵
    "road_status_critical": 4,   # 4 为严重拥堵，立即报
    # 数据链路：超过 N 分钟没有新周期就报警
    "delay_minutes": 30,
}

LEVEL_TEXT = {1: "畅通", 2: "缓行", 3: "拥堵", 4: "严重拥堵"}

# 预警只盯扬州：城市级规则不再对全省 11 市生效，避免"南京堵了扬州大屏报警"。
# 区域（area_list_yz）和道路（traffic_road_watch）本身就是扬州口径，无需过滤。
FOCUS_CITY_CODE = os.getenv("FOCUS_CITY_CODE", "346")   # 346 = 扬州（百度城市编码）
FOCUS_CITY_NAME = os.getenv("FOCUS_CITY_NAME", "扬州")

# 正常指向 alert_event；验证规则时可以指向 alert_event_test，避免污染生产告警
ALERT_TABLE = os.getenv("ALERT_TABLE", "alert_event")

DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER", "root"),
    "password": os.getenv("MYSQL_ROOT_PASSWORD", ""),
    "database": os.getenv("MYSQL_DATABASE", "traffic"),
    "charset": "utf8mb4",
    "cursorclass": DictCursor,
    "autocommit": True,
}


def now_cst() -> datetime:
    """数据库里的时间都是北京时间且不带时区，比较前统一成"北京时间的 naive 值"。

    这样即使 VM 的系统时区是 UTC，算出来的延迟也不会差 8 小时。
    """
    return datetime.now(CST).replace(tzinfo=None)


def connect() -> pymysql.connections.Connection:
    password = os.getenv("MYSQL_ROOT_PASSWORD")
    if not password:
        raise SystemExit("缺少环境变量 MYSQL_ROOT_PASSWORD，请先 source ~/traffic/.env")
    return pymysql.connect(**DB_CONFIG)


def latest_cycle(conn: pymysql.connections.Connection, table: str) -> datetime | None:
    with conn.cursor() as cur:
        cur.execute(f"SELECT MAX(cycle_time) AS c FROM {table}")
        row = cur.fetchone()
    return row["c"] if row and row["c"] else None


# ---------------------------------------------------------------------------
# 四类规则：每个函数返回候选预警列表，不直接写库
# ---------------------------------------------------------------------------


def check_city(conn: pymysql.connections.Connection, at: datetime | None) -> tuple[datetime | None, list[dict[str, Any]]]:
    cycle = at or latest_cycle(conn, "rt_city_snapshot")
    if cycle is None:
        return None, []
    with conn.cursor() as cur:
        cur.execute(
            "SELECT city_code, city_name, index_value FROM rt_city_snapshot "
            "WHERE cycle_time=%s AND city_code=%s",
            (cycle, FOCUS_CITY_CODE),
        )
        rows = cur.fetchall()

    candidates: list[dict[str, Any]] = []
    for row in rows:
        value = float(row["index_value"]) if row["index_value"] is not None else None
        if value is None or value < THRESHOLDS["city_warning"]:
            continue
        critical = value >= THRESHOLDS["city_critical"]
        threshold = THRESHOLDS["city_critical"] if critical else THRESHOLDS["city_warning"]
        candidates.append(
            {
                "entity_id": row["city_code"],
                "value": value,
                "threshold": threshold,
                "level": "critical" if critical else "warning",
                "detail": f"{row['city_name']} 拥堵指数 {value:.3f}，超过{'严重拥堵' if critical else '缓行'}阈值 {threshold}",
            }
        )
    return cycle, candidates


def check_area(conn: pymysql.connections.Connection, at: datetime | None) -> tuple[datetime | None, list[dict[str, Any]]]:
    cycle = at or latest_cycle(conn, "rt_area_snapshot")
    if cycle is None:
        return None, []
    with conn.cursor() as cur:
        cur.execute(
            "SELECT area_id, area_name, congest_index FROM rt_area_snapshot WHERE cycle_time=%s",
            (cycle,),
        )
        rows = cur.fetchall()

    candidates: list[dict[str, Any]] = []
    for row in rows:
        value = float(row["congest_index"]) if row["congest_index"] is not None else None
        if value is None or value < THRESHOLDS["area_warning"]:
            continue
        critical = value >= THRESHOLDS["area_critical"]
        threshold = THRESHOLDS["area_critical"] if critical else THRESHOLDS["area_warning"]
        candidates.append(
            {
                "entity_id": str(row["area_id"]),
                "value": value,
                "threshold": threshold,
                "level": "critical" if critical else "warning",
                "detail": f"{row['area_name']} 拥堵指数 {value:.2f}，超过阈值 {threshold}",
            }
        )
    return cycle, candidates


def check_road(conn: pymysql.connections.Connection, at: datetime | None) -> tuple[datetime | None, list[dict[str, Any]]]:
    cycle = at or latest_cycle(conn, "rt_road_status")
    if cycle is None:
        return None, []
    with conn.cursor() as cur:
        cur.execute(
            "SELECT road_name, eval_status, status_desc FROM rt_road_status WHERE cycle_time=%s",
            (cycle,),
        )
        rows = cur.fetchall()

    candidates: list[dict[str, Any]] = []
    for row in rows:
        status = row["eval_status"]
        if status is None or status < THRESHOLDS["road_status_warning"]:
            continue

        # 严重拥堵立刻报；普通拥堵要求连续 N 个周期都拥堵，避免瞬时抖动误报
        if status >= THRESHOLDS["road_status_critical"]:
            level = "critical"
            detail = f"{row['road_name']} 处于严重拥堵（状态 {status}）"
        else:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT eval_status FROM rt_road_status
                       WHERE road_name=%s AND cycle_time<=%s
                       ORDER BY cycle_time DESC LIMIT %s""",
                    (row["road_name"], cycle, THRESHOLDS["road_persist_cycles"]),
                )
                history = [item["eval_status"] for item in cur.fetchall()]
            need = THRESHOLDS["road_persist_cycles"]
            if len(history) < need or any(item is None or item < THRESHOLDS["road_status_warning"] for item in history):
                continue
            level = "warning"
            detail = f"{row['road_name']} 连续 {need} 个周期拥堵（当前{row['status_desc'] or ''}）"

        candidates.append(
            {
                "entity_id": row["road_name"],
                "value": float(status),
                "threshold": float(THRESHOLDS["road_status_critical"] if level == "critical" else THRESHOLDS["road_status_warning"]),
                "level": level,
                "detail": detail,
            }
        )
    return cycle, candidates


def check_delay(conn: pymysql.connections.Connection) -> tuple[datetime | None, list[dict[str, Any]]]:
    """链路自身健康：最新周期距今超过阈值就报，防止"大屏看着正常其实是旧数据"。"""
    cycles = [latest_cycle(conn, table) for table in ("rt_city_snapshot", "rt_road_status", "rt_area_snapshot")]
    cycles = [item for item in cycles if item]
    if not cycles:
        return None, []
    newest = max(cycles)
    minutes = int((now_cst() - newest).total_seconds() // 60)
    if minutes < THRESHOLDS["delay_minutes"]:
        return newest, []
    return newest, [
        {
            "entity_id": "traffic.raw",
            "value": float(minutes),
            "threshold": float(THRESHOLDS["delay_minutes"]),
            "level": "warning",
            "detail": f"数据已 {minutes} 分钟没有更新（阈值 {THRESHOLDS['delay_minutes']} 分钟），请检查采集器 / forwarder / consumer",
        }
    ]


# ---------------------------------------------------------------------------
# 写库：同一实体同一指标只保留一条 active，条件消失自动恢复
# ---------------------------------------------------------------------------


def apply_rule(
    conn: pymysql.connections.Connection,
    metric: str,
    entity_type: str,
    alert_time: datetime,
    candidates: list[dict[str, Any]],
    dry_run: bool = False,
) -> tuple[int, int, int]:
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT id, entity_id, level FROM {ALERT_TABLE} WHERE metric=%s AND status='active'",
            (metric,),
        )
        actives = {row["entity_id"]: row for row in cur.fetchall()}

    created = updated = recovered = 0
    keys = set()

    for item in candidates:
        keys.add(item["entity_id"])
        existing = actives.get(item["entity_id"])
        if dry_run:
            print(f"  [dry-run] {'更新' if existing else '新增'} {metric} {item['entity_id']} -> {item['detail']}")
            continue
        with conn.cursor() as cur:
            if existing:
                # alert_time 是"首次触发"，永远不动；只推进 last_seen 和峰值。
                # GREATEST 保证回溯重放旧周期时，last_seen/peak 不会被改小。
                cur.execute(
                    f"""UPDATE {ALERT_TABLE}
                       SET level=%s, value=%s, threshold_value=%s, detail=%s,
                           last_seen=GREATEST(last_seen, %s),
                           peak_value=GREATEST(peak_value, %s)
                       WHERE id=%s""",
                    (
                        item["level"],
                        item["value"],
                        item["threshold"],
                        item["detail"],
                        alert_time,
                        item["value"],
                        existing["id"],
                    ),
                )
                updated += 1
            else:
                cur.execute(
                    f"""INSERT INTO {ALERT_TABLE}
                       (alert_time, last_seen, level, entity_type, entity_id, metric,
                        value, peak_value, threshold_value, status, detail)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'active',%s)""",
                    (
                        alert_time,
                        alert_time,
                        item["level"],
                        entity_type,
                        item["entity_id"],
                        metric,
                        item["value"],
                        item["value"],
                        item["threshold"],
                        item["detail"],
                    ),
                )
                created += 1

    # 条件不再成立的，标记 recovered，而不是删掉——保留事件历史才能算"持续了多久"
    for entity_id, row in actives.items():
        if entity_id in keys:
            continue
        if dry_run:
            print(f"  [dry-run] 恢复 {metric} {entity_id}")
            continue
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE {ALERT_TABLE} SET status='recovered', recovered_at=%s WHERE id=%s",
                (now_cst(), row["id"]),
            )
        recovered += 1

    return created, updated, recovered


def evaluate(conn: pymysql.connections.Connection, at: datetime | None, dry_run: bool = False) -> None:
    rules = [
        ("city_index", "city", check_city),
        ("area_index", "area", check_area),
        ("road_status", "road", check_road),
    ]
    totals = [0, 0, 0]

    for metric, entity_type, func in rules:
        cycle, candidates = func(conn, at)
        if cycle is None:
            print(f"{metric}: 没有可用周期，跳过")
            continue
        created, updated, recovered = apply_rule(conn, metric, entity_type, cycle, candidates, dry_run)
        totals = [totals[0] + created, totals[1] + updated, totals[2] + recovered]
        print(f"{metric}: 周期 {cycle} 候选 {len(candidates)}，新增 {created}，更新 {updated}，恢复 {recovered}")

    # 回溯历史时不评估"数据延迟"，否则一定误报
    if at is None:
        cycle, candidates = check_delay(conn)
        if cycle is not None:
            created, updated, recovered = apply_rule(conn, "data_delay", "pipeline", now_cst(), candidates, dry_run)
            totals = [totals[0] + created, totals[1] + updated, totals[2] + recovered]
            print(f"data_delay: 候选 {len(candidates)}，新增 {created}，更新 {updated}，恢复 {recovered}")

    print(f"结束：新增 {totals[0]}，更新 {totals[1]}，恢复 {totals[2]}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 8 预警规则引擎")
    parser.add_argument("--at", default=None, help="回溯指定周期，格式 'YYYY-MM-DD HH:MM:SS'，不填则用最新周期")
    parser.add_argument("--loop", action="store_true", help="常驻，按 --interval 秒循环评估")
    parser.add_argument("--interval", type=float, default=60.0, help="常驻模式下的评估间隔秒数")
    parser.add_argument("--duration-min", type=float, default=0, help="常驻模式下运行指定分钟后自动退出，0 表示一直运行")
    parser.add_argument("--dry-run", action="store_true", help="只打印结果，不写数据库")
    args = parser.parse_args()

    at = datetime.strptime(args.at, "%Y-%m-%d %H:%M:%S") if args.at else None
    deadline = time.time() + args.duration_min * 60 if args.duration_min > 0 else None
    conn = connect()
    try:
        if not args.loop:
            evaluate(conn, at, args.dry_run)
            return
        while True:
            if deadline and time.time() >= deadline:
                print(f"到达运行时长 {args.duration_min:g} 分钟，退出")
                return
            print(f"=== {datetime.now():%Y-%m-%d %H:%M:%S} 开始评估 ===")
            evaluate(conn, at, args.dry_run)
            time.sleep(max(args.interval, 10.0))
    except KeyboardInterrupt:
        print("停止")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
