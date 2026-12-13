"""调度器：按固定周期运行采集任务，并写入原始文件与采集清单。"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable

from .http_client import HttpClient
from .lbs_jobs import fetch_traffic_road_watch
from .models import JobContext, JobResult
from .settings import load_config
from .storage import Manifest, RawStore, bucket_time, iso, now_cst
from .web_jobs import (
    fetch_area_list_yz,
    fetch_city_details,
    fetch_city_list,
    fetch_curvehistory_js,
    fetch_curvehistory_yz_peaks,
    fetch_district_rank_yz,
    fetch_hisarealist_yz,
    fetch_predict_yz,
    fetch_road_rank_yz,
    fetch_weather_yz,
)

logger = logging.getLogger("collector")

JOB_FUNCS: dict[str, Callable[[JobContext], JobResult]] = {
    "city_list": fetch_city_list,
    "city_details": fetch_city_details,
    "district_rank_yz": fetch_district_rank_yz,
    "road_rank_yz": fetch_road_rank_yz,
    "area_list_yz": fetch_area_list_yz,
    "weather_yz": fetch_weather_yz,
    "predict_yz": fetch_predict_yz,
    "curvehistory_js": fetch_curvehistory_js,
    "curvehistory_yz_peaks": fetch_curvehistory_yz_peaks,
    "hisarealist_yz": fetch_hisarealist_yz,
    "traffic_road_watch": fetch_traffic_road_watch,
}


@dataclass
class ScheduledJob:
    name: str
    func: Callable[[JobContext], JobResult]
    enabled: bool = True
    interval_min: int = 5
    offset_sec: int = 60
    at: str | None = None
    next_run: datetime | None = field(default=None)


def build_jobs(cfg: dict[str, Any], now: datetime) -> list[ScheduledJob]:
    jobs: list[ScheduledJob] = []
    for name, spec in cfg.get("jobs", {}).items():
        func = JOB_FUNCS.get(name)
        if func is None:
            logger.warning("未知任务 %s，已跳过", name)
            continue
        job = ScheduledJob(
            name=name,
            func=func,
            enabled=bool(spec.get("enabled", True)),
            interval_min=int(spec.get("interval_min", 5)),
            offset_sec=int(spec.get("offset_sec", 60)),
            at=spec.get("at"),
        )
        job.next_run = compute_next_run(job, now)
        jobs.append(job)
    return jobs


def compute_next_run(job: ScheduledJob, now: datetime) -> datetime:
    if job.at:
        hour, minute = (int(part) for part in job.at.split(":", 1))
        target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        return target

    interval_sec = max(1, job.interval_min) * 60
    anchor = now.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = (now - anchor).total_seconds()
    bucket_index = int(elapsed // interval_sec)
    candidate = bucket_index * interval_sec + job.offset_sec
    if candidate <= elapsed:
        candidate += interval_sec
    return anchor + timedelta(seconds=candidate)


def build_context(cfg: dict[str, Any], now: datetime) -> JobContext:
    req = cfg["request"]
    web_cfg = cfg["web"]
    lbs_cfg = cfg["lbs"]
    web = HttpClient(
        web_cfg["base_url"],
        timeout_sec=req["timeout_sec"],
        retries=req["retries"],
        retry_backoff_sec=req["retry_backoff_sec"],
        qps=req["web_qps"],
        user_agent=req.get("user_agent"),
        accept_language=req.get("accept_language"),
        cookie=web_cfg.get("cookie") or None,
        referer=web_cfg.get("referer") or None,
    )
    lbs = HttpClient(
        lbs_cfg["base_url"],
        timeout_sec=req["timeout_sec"],
        retries=req["retries"],
        retry_backoff_sec=req["retry_backoff_sec"],
        qps=req["api_qps"],
        user_agent=req.get("user_agent"),
        accept_language=req.get("accept_language"),
    )
    store = RawStore(cfg["_base_dir"], cfg["_data_dir"])
    manifest = Manifest(cfg["_manifest_db"])
    return JobContext(cfg=cfg, web=web, lbs=lbs, store=store, manifest=manifest, now=now)


def run_job(job: ScheduledJob, ctx: JobContext) -> None:
    started = time.monotonic()
    ctx.now = now_cst()
    cycle_time = bucket_time(ctx.now, min(job.interval_min, 5)) if not job.at else ctx.now
    try:
        result = job.func(ctx)
    except Exception as exc:  # noqa: BLE001 - 采集任务失败要落清单，不能中断调度
        duration = int((time.monotonic() - started) * 1000)
        logger.exception("任务 %s 失败", job.name)
        ctx.manifest.record(
            cycle_id=iso(cycle_time),
            job=job.name,
            source="unknown",
            service="unknown",
            endpoint="",
            params={},
            data_time=iso(bucket_time(ctx.now, 5)),
            ingest_time=ctx.now,
            http_status=0,
            record_count=0,
            request_count=0,
            file_path=None,
            duration_ms=duration,
            error=str(exc),
        )
        return

    if result.skipped:
        logger.info("任务 %s 跳过：%s", job.name, result.error)
        ctx.manifest.record(
            cycle_id=iso(cycle_time),
            job=job.name,
            source="baidu_lbs" if result.service == "traffic" else "baidu_web",
            service=result.service,
            endpoint=result.endpoint,
            params=result.params,
            data_time=result.data_time,
            ingest_time=ctx.now,
            http_status=0,
            record_count=0,
            request_count=0,
            file_path=None,
            duration_ms=int((time.monotonic() - started) * 1000),
            error=f"SKIPPED: {result.error}",
        )
        return

    if ctx.manifest.has_success(job.name, result.data_time):
        logger.info("任务 %s data_time=%s 已采集过，跳过重复写入", job.name, result.data_time)
        return

    file_path = None
    if result.responses:
        file_path = ctx.store.save_job(
            job.name,
            "baidu_lbs" if result.service == "traffic" else "baidu_web",
            cycle_time=cycle_time,
            data_time=result.data_time,
            ingest_time=ctx.now,
            params=result.params,
            responses=result.responses,
        )

    duration = int((time.monotonic() - started) * 1000)
    http_status = 200 if result.responses else 0
    ctx.manifest.record(
        cycle_id=iso(cycle_time),
        job=job.name,
        source="baidu_lbs" if result.service == "traffic" else "baidu_web",
        service=result.service,
        endpoint=result.endpoint,
        params=result.params,
        data_time=result.data_time,
        ingest_time=ctx.now,
        http_status=http_status,
        record_count=result.record_count,
        request_count=result.request_count,
        file_path=file_path,
        duration_ms=duration,
        error=result.error,
    )
    logger.info(
        "任务 %s | data_time=%s | records=%s | requests=%s | %s ms | %s",
        job.name,
        result.data_time,
        result.record_count,
        result.request_count,
        duration,
        "OK" if not result.error else f"PARTIAL: {result.error}",
    )


def run_once(only: set[str] | None = None) -> None:
    cfg = load_config()
    now = now_cst()
    ctx = build_context(cfg, now)
    jobs = build_jobs(cfg, now)
    if only:
        jobs = [job for job in jobs if job.name in only]
    for job in jobs:
        if job.enabled:
            run_job(job, ctx)
    ctx.manifest.close()
    print(f"\n完成。原始数据目录：{cfg['_data_dir']}")
    print(f"采集清单：{cfg['_manifest_db']}")


def run_forever(only: set[str] | None = None, duration_min: int | None = None) -> None:
    cfg = load_config()
    jobs = build_jobs(cfg, now_cst())
    ctx = build_context(cfg, now_cst())
    if only:
        for job in jobs:
            if job.name not in only:
                job.enabled = False
    started_at = now_cst()
    deadline = started_at + timedelta(minutes=duration_min) if duration_min else None
    logger.info(
        "调度启动，共 %s 个任务%s",
        sum(1 for j in jobs if j.enabled),
        f"，计划运行 {duration_min} 分钟后退出" if duration_min else "",
    )
    for job in jobs:
        if job.enabled:
            logger.info("  %s -> 下次 %s", job.name, job.next_run)

    try:
        while True:
            now = now_cst()
            if deadline and now >= deadline:
                logger.info("运行时长已到（%s 分钟），退出调度", duration_min)
                break
            for job in sorted(jobs, key=lambda item: item.next_run or now):
                if not job.enabled or job.next_run is None:
                    continue
                if job.next_run <= now:
                    run_job(job, ctx)
                    job.next_run = compute_next_run(job, now_cst())
            time.sleep(5)
    except KeyboardInterrupt:
        logger.info("收到中断，退出调度")
    finally:
        ctx.manifest.close()
