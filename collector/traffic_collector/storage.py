"""原始数据落盘与采集清单（SQLite）。"""
from __future__ import annotations

import gzip
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

CST = timezone(timedelta(hours=8))


def now_cst() -> datetime:
    return datetime.now(CST)


def iso(dt: datetime) -> str:
    return dt.astimezone(CST).isoformat(timespec="seconds")


def compact(dt: datetime) -> str:
    return dt.astimezone(CST).strftime("%Y%m%d_%H%M")


def compact_seconds(dt: datetime) -> str:
    return dt.astimezone(CST).strftime("%Y%m%d_%H%M%S")


def parse_baidu_minute(value: Any) -> datetime | None:
    """解析百度常见时间戳：202611261300。"""
    text = str(value or "").strip()
    if len(text) >= 12 and text[:12].isdigit():
        try:
            return datetime.strptime(text[:12], "%Y%m%d%H%M").replace(tzinfo=CST)
        except ValueError:
            return None
    return None


def bucket_time(dt: datetime, interval_min: int) -> datetime:
    """向下对齐到 interval_min 分钟。"""
    minute = (dt.minute // interval_min) * interval_min
    return dt.replace(minute=minute, second=0, microsecond=0)


class RawStore:
    def __init__(self, base_dir: str | Path, data_dir: str | Path) -> None:
        self.base_dir = Path(base_dir)
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def save_job(
        self,
        job: str,
        source: str,
        *,
        cycle_time: datetime,
        data_time: str,
        ingest_time: datetime,
        params: dict[str, Any],
        responses: list[dict[str, Any]],
    ) -> str:
        cyc = cycle_time.astimezone(CST)
        part = (
            self.data_dir
            / "raw"
            / source
            / job
            / f"dt={cyc.strftime('%Y-%m-%d')}"
            / f"hour={cyc.strftime('%H')}"
            / f"minute={cyc.strftime('%M')}"
        )
        part.mkdir(parents=True, exist_ok=True)
        filename = f"{job}_{compact(cyc)}_{compact_seconds(ingest_time)}.json.gz"
        path = part / filename

        envelope = {
            "job": job,
            "source": source,
            "cycle_time": iso(cyc),
            "data_time": data_time,
            "ingest_time": iso(ingest_time),
            "params": params,
            "response_count": len(responses),
            "responses": responses,
        }
        tmp = path.with_suffix(path.suffix + ".tmp")
        with gzip.open(tmp, "wt", encoding="utf-8") as f:
            json.dump(envelope, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, path)
        return str(path.relative_to(self.base_dir))


class Manifest:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cycle_id TEXT NOT NULL,
                job TEXT NOT NULL,
                source TEXT NOT NULL,
                service TEXT,
                endpoint TEXT,
                params TEXT,
                data_time TEXT,
                ingest_time TEXT,
                http_status INTEGER,
                record_count INTEGER DEFAULT 0,
                request_count INTEGER DEFAULT 0,
                file_path TEXT,
                duration_ms INTEGER,
                error TEXT,
                created_at TEXT NOT NULL
            )
            """
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_runs_job_time ON runs(job, data_time)"
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_runs_service_time ON runs(service, ingest_time)"
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def has_success(self, job: str, data_time: str) -> bool:
        row = self.conn.execute(
            """
            SELECT 1 FROM runs
            WHERE job = ? AND data_time = ? AND (error IS NULL OR error = '')
            LIMIT 1
            """,
            (job, data_time),
        ).fetchone()
        return row is not None

    def record(
        self,
        *,
        cycle_id: str,
        job: str,
        source: str,
        service: str,
        endpoint: str,
        params: dict[str, Any],
        data_time: str,
        ingest_time: datetime,
        http_status: int,
        record_count: int,
        request_count: int,
        file_path: str | None,
        duration_ms: int,
        error: str | None,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO runs (
                cycle_id, job, source, service, endpoint, params, data_time,
                ingest_time, http_status, record_count, request_count,
                file_path, duration_ms, error, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                cycle_id,
                job,
                source,
                service,
                endpoint,
                json.dumps(params, ensure_ascii=False),
                data_time,
                iso(ingest_time),
                http_status,
                record_count,
                request_count,
                file_path,
                duration_ms,
                error,
                iso(now_cst()),
            ),
        )
        self.conn.commit()

    def api_calls_today(self, service: str, day: datetime | None = None) -> int:
        day_prefix = (day or now_cst()).astimezone(CST).strftime("%Y-%m-%d")
        row = self.conn.execute(
            """
            SELECT COALESCE(SUM(request_count), 0)
            FROM runs
            WHERE source = 'baidu_lbs'
              AND service = ?
              AND substr(ingest_time, 1, 10) = ?
            """,
            (service, day_prefix),
        ).fetchone()
        return int(row[0] or 0)
