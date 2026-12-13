"""百度地图 LBS 交通态势 API 采集（消耗实时路况配额）。"""
from __future__ import annotations

from typing import Any

from .http_client import baidu_sn, is_baidu_ok
from .models import JobContext, JobResult
from .settings import has_valid_ak, has_valid_sk
from .storage import bucket_time, iso


def _road_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    rows = payload.get("road_traffic")
    return rows if isinstance(rows, list) else []


def _status(payload: dict[str, Any]) -> int:
    try:
        return int(payload.get("status", 0))
    except (TypeError, ValueError):
        return -1


def _auth_error(status: int, has_sk: bool) -> str | None:
    if status == 211:
        if has_sk:
            return "SN 校验失败：请核对 config.local.json 的 lbs.sk 是否与控制台 Security Key 一致"
        return "AK 是 SN 校验模式：请在 config.local.json 的 lbs.sk 填控制台 Security Key"
    if status == 210:
        return "IP 白名单校验失败：当前出口 IP 不在 AK 白名单内"
    return None


def fetch_traffic_road_watch(ctx: JobContext) -> JobResult:
    """按道路名查询实时路况；默认只保 6 条主干道，5 分钟一次。

    配额说明：2000 次/日 ÷ 288 个 5 分钟周期 ≈ 6.9 次/周期。
    6 条道路 × 288 = 1728 次/日，占 86.4%，留 272 次给重试和预警加密。
    """
    if not has_valid_ak(ctx.cfg):
        return JobResult(
            endpoint="/traffic/v1/road",
            service="traffic",
            data_time=iso(bucket_time(ctx.now, 5)),
            skipped=True,
            error="AK 未配置：请在 config.local.json 填写 lbs.ak 后重跑",
        )

    yz = ctx.cfg["yangzhou"]
    roads = list(ctx.cfg.get("yangzhou", {}).get("watch_roads", []))
    planned = len(roads)
    quota = int(ctx.cfg["quotas"]["traffic"])
    used = ctx.manifest.api_calls_today("traffic", ctx.now)
    if used + planned > quota:
        return JobResult(
            endpoint="/traffic/v1/road",
            service="traffic",
            data_time=iso(bucket_time(ctx.now, 5)),
            skipped=True,
            error=f"实时路况配额不足：今日已用 {used}/{quota}，本次需要 {planned}",
        )

    ak = ctx.cfg["lbs"]["ak"].strip()
    sk = (ctx.cfg["lbs"].get("sk") or "").strip()
    has_sk = has_valid_sk(ctx.cfg)
    responses: list[dict[str, Any]] = []
    errors: list[str] = []
    total_sections = 0

    for road in roads:
        ordered: list[tuple[str, Any]] = [
            ("road_name", road),
            ("city", yz["name"]),
            ("ak", ak),
        ]
        if has_sk:
            sn = baidu_sn("/traffic/v1/road", ordered, sk)
            ordered.append(("sn", sn))
        params = dict(ordered)

        try:
            response = ctx.lbs.get_json("/traffic/v1/road", params, service="traffic")
            responses.append(response)
            payload = response["payload"]
            status = _status(payload)
            auth_error = _auth_error(status, has_sk)
            if auth_error:
                errors.append(f"{road}: {auth_error}")
                # 鉴权类错误对同一个 AK 的所有道路都一样，立即停止，避免白耗配额
                break
            if is_baidu_ok(payload):
                total_sections += len(_road_rows(payload))
            else:
                errors.append(f"{road}: {payload.get('message') or status}")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{road}: {exc}")

    actual_requests = sum(int(r.get("attempts", 1)) for r in responses)
    return JobResult(
        endpoint="/traffic/v1/road",
        service="traffic",
        responses=responses,
        data_time=iso(bucket_time(ctx.now, 5)),
        record_count=total_sections,
        request_count=actual_requests,
        params={
            "city": yz["name"],
            "roads": roads,
            "auth": "sn" if has_sk else "unsigned",
        },
        error="; ".join(errors) if errors else None,
    )
