"""汇总采集清单与字段目录，输出到控制台和 data/analysis/。"""
from __future__ import annotations

import gzip
import json
import os
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

from .storage import now_cst

# 江苏 11 个城市的 cityCode；用于从全国 101 城里筛出江苏子集
JIANGSU_CITY_CODES = {
    "315",  # 南京
    "224",  # 苏州
    "316",  # 徐州
    "160",  # 镇江
    "317",  # 无锡
    "347",  # 连云港
    "161",  # 南通
    "346",  # 扬州
    "162",  # 淮安
    "223",  # 盐城
    "348",  # 常州
}


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _collect_keys(obj: Any, prefix: str = "", out: set[str] | None = None, depth: int = 0) -> set[str]:
    if out is None:
        out = set()
    if depth > 3:
        return out
    if isinstance(obj, dict):
        for key, value in obj.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            out.add(path)
            _collect_keys(value, path, out, depth + 1)
    elif isinstance(obj, list) and obj:
        _collect_keys(obj[0], f"{prefix}[]", out, depth + 1)
    return out


def _load_latest_payload(conn: sqlite3.Connection, job: str) -> tuple[str, Any] | None:
    row = conn.execute(
        """
        SELECT file_path FROM runs
        WHERE job = ? AND file_path IS NOT NULL AND (error IS NULL OR error = '')
        ORDER BY ingest_time DESC LIMIT 1
        """,
        (job,),
    ).fetchone()
    if not row or not row[0]:
        return None
    path = Path(row[0])
    if not path.is_absolute():
        # 清单里存的是相对项目路径，这里按 collector 目录解析
        path = Path(__file__).resolve().parent.parent / path
    if not path.exists():
        return None
    with gzip.open(path, "rt", encoding="utf-8") as f:
        envelope = json.load(f)
    responses = envelope.get("responses", [])
    payload = responses[0].get("payload") if responses else {}
    return str(path), payload


def run_analysis(cfg: dict[str, Any]) -> None:
    db_path = Path(cfg["_manifest_db"])
    if not db_path.exists():
        print("采集清单不存在，请先运行 python run.py --once")
        return

    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        """
        SELECT job, source, service,
               COUNT(*) AS runs,
               SUM(CASE WHEN error IS NULL OR error = '' THEN 1 ELSE 0 END) AS ok_runs,
               SUM(CASE WHEN error LIKE 'SKIPPED:%' THEN 1 ELSE 0 END) AS skipped_runs,
               MAX(data_time) AS latest_data_time,
               MAX(ingest_time) AS latest_ingest,
               SUM(record_count) AS records,
               SUM(request_count) AS requests
        FROM runs
        GROUP BY job, source, service
        ORDER BY job
        """
    ).fetchall()

    print("\n=== 任务汇总 ===")
    print(
        f"{'job':24s} {'runs':>5s} {'ok':>5s} {'skip':>5s} "
        f"{'records':>9s} {'requests':>9s} {'latest_data_time':>22s}"
    )
    for row in rows:
        job, _source, _service, runs, ok_runs, skipped, latest_data_time, latest_ingest, records, requests = row
        lag = ""
        dt = _parse_iso(latest_data_time)
        it = _parse_iso(latest_ingest)
        if dt and it and dt.hour != 0:
            lag = f" lag={int((it - dt).total_seconds() // 60)}min"
        print(
            f"{job:24s} {runs:5d} {int(ok_runs or 0):5d} {int(skipped or 0):5d} "
            f"{int(records or 0):9d} {int(requests or 0):9d} "
            f"{(latest_data_time or '-'):>22s}{lag}"
        )

    print("\n=== 今日 LBS API 配额 ===")
    today = now_cst().strftime("%Y-%m-%d")
    quota_rows = conn.execute(
        """
        SELECT service, COALESCE(SUM(request_count), 0) AS used
        FROM runs WHERE source = 'baidu_lbs' AND substr(ingest_time, 1, 10) = ?
        GROUP BY service
        """,
        (today,),
    ).fetchall()
    quotas = cfg.get("quotas", {})
    for service, used in quota_rows:
        limit = quotas.get(service)
        suffix = f" / {limit} ({used / limit:.1%})" if limit else ""
        print(f"{service:10s} used={used}{suffix}")

    print("\n=== 最新文件字段目录 ===")
    catalog: dict[str, Any] = {}
    for row in rows:
        job = row[0]
        latest = _load_latest_payload(conn, job)
        if not latest:
            continue
        path, payload = latest
        keys = sorted(_collect_keys(payload))
        catalog[job] = {"latest_file": path, "top_level_keys": keys[:80]}
        print(f"\n[{job}] {path}")
        print("  " + ", ".join(keys[:30]) + (" ..." if len(keys) > 30 else ""))

    out_dir = Path(cfg["_data_dir"]) / "analysis"
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = {
        "generated_at": now_cst().isoformat(timespec="seconds"),
        "jobs": [
            {
                "job": r[0],
                "source": r[1],
                "service": r[2],
                "runs": r[3],
                "ok_runs": int(r[4] or 0),
                "skipped_runs": int(r[5] or 0),
                "latest_data_time": r[6],
                "latest_ingest": r[7],
                "records": int(r[8] or 0),
                "requests": int(r[9] or 0),
            }
            for r in rows
        ],
    }
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (out_dir / "field_catalog.json").write_text(
        json.dumps(catalog, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    # 全国城市榜单保留 101 城原始数据；分析层只导出江苏 11 市，供横向对比和大屏使用
    city_latest = _load_latest_payload(conn, "city_list")
    if city_latest:
        _, city_payload = city_latest
        city_items = city_payload.get("data", {}).get("list", []) if isinstance(city_payload, dict) else []
        jiangsu_cities = [
            item for item in city_items
            if str(item.get("provincename", "")).replace("省", "") == "江苏"
            or str(item.get("citycode", "")) in JIANGSU_CITY_CODES
        ]
        jiangsu_path = out_dir / "jiangsu_cities.json"
        jiangsu_path.write_text(
            json.dumps(
                {
                    "generated_at": now_cst().isoformat(timespec="seconds"),
                    "source": str(city_latest[0]),
                    "count": len(jiangsu_cities),
                    "cities": jiangsu_cities,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        print(f"已输出：{jiangsu_path}（{len(jiangsu_cities)} 市）")

    print(f"\n已输出：{out_dir / 'summary.json'}")
    print(f"已输出：{out_dir / 'field_catalog.json'}")

    # 原始数据体积
    total_bytes = 0
    file_rows = conn.execute(
        "SELECT file_path FROM runs WHERE file_path IS NOT NULL"
    ).fetchall()
    for (file_path,) in file_rows:
        if not file_path:
            continue
        path = Path(file_path)
        if not path.is_absolute():
            path = Path(__file__).resolve().parent.parent / path
        if path.exists():
            total_bytes += os.path.getsize(path)
    print(f"原始压缩文件合计：{total_bytes / 1024 / 1024:.2f} MB")
    conn.close()
