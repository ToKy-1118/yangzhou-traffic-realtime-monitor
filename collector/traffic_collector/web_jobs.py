"""百度交通指数网页接口采集任务（不消耗 LBS API 配额）。"""
from __future__ import annotations

from datetime import timedelta
from typing import Any

from .http_client import is_baidu_ok
from .models import JobContext, JobResult
from .storage import bucket_time, iso, parse_baidu_minute


def _data(payload: dict[str, Any]) -> Any:
    return payload.get("data") if isinstance(payload, dict) else None


def _list_rows(payload: dict[str, Any], key: str = "list") -> list[dict[str, Any]]:
    data = _data(payload)
    if isinstance(data, dict):
        rows = data.get(key)
        return rows if isinstance(rows, list) else []
    if isinstance(data, list):
        return [row for row in data if isinstance(row, dict)]
    return []


def _first_time(payload: dict[str, Any], field: str) -> Any:
    rows = _list_rows(payload)
    return rows[0].get(field) if rows else None


def fetch_city_list(ctx: JobContext) -> JobResult:
    response = ctx.web.get_json("/trafficindex/city/list", {}, service="web")
    payload = response["payload"]
    rows = _list_rows(payload)
    dt = parse_baidu_minute(_first_time(payload, "time")) or bucket_time(ctx.now, 5)
    return JobResult(
        endpoint="/trafficindex/city/list",
        service="web",
        responses=[response],
        data_time=iso(dt),
        record_count=len(rows),
        request_count=1,
        params={},
        error=None if rows and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )


def fetch_city_details(ctx: JobContext) -> JobResult:
    responses: list[dict[str, Any]] = []
    errors: list[str] = []
    first_time = None
    for city in ctx.cfg["jiangsu_cities"]:
        params = {"cityCode": city["code"]}
        try:
            response = ctx.web.get_json(
                "/trafficindex/city/details/", params, service="web"
            )
            responses.append(response)
            payload = response["payload"]
            if is_baidu_ok(payload):
                detail = _data(payload) or {}
                first_time = first_time or detail.get("updatetime")
            else:
                errors.append(f"{city['name']}: {payload.get('message')}")
        except Exception as exc:  # noqa: BLE001 - 单个城市失败不影响其它城市
            errors.append(f"{city['name']}: {exc}")

    dt = parse_baidu_minute(first_time) or bucket_time(ctx.now, 15)
    success = sum(1 for r in responses if is_baidu_ok(r["payload"]))
    return JobResult(
        endpoint="/trafficindex/city/details/",
        service="web",
        responses=responses,
        data_time=iso(dt),
        record_count=success,
        request_count=len(ctx.cfg["jiangsu_cities"]),
        params={"cityCodes": [c["code"] for c in ctx.cfg["jiangsu_cities"]]},
        error="; ".join(errors) if errors else None,
    )


def fetch_district_rank_yz(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    params = {"cityCode": yz["city_code"], "roadtype": "0"}
    response = ctx.web.get_json(
        "/trafficindex/city/districtrank/", params, service="web"
    )
    payload = response["payload"]
    rows = _list_rows(payload)
    dt = parse_baidu_minute(_first_time(payload, "timeHuman")) or bucket_time(ctx.now, 5)
    return JobResult(
        endpoint="/trafficindex/city/districtrank/",
        service="web",
        responses=[response],
        data_time=iso(dt),
        record_count=len(rows),
        request_count=1,
        params={"cityCode": yz["city_code"], "roadtype": "0"},
        error=None if rows and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )


def fetch_road_rank_yz(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    params = {"cityCode": yz["city_code"], "roadtype": "11"}
    response = ctx.web.get_json(
        "/trafficindex/city/roadrank/", params, service="web"
    )
    payload = response["payload"]
    rows = _list_rows(payload)
    dt = parse_baidu_minute(_first_time(payload, "time")) or bucket_time(ctx.now, 5)
    return JobResult(
        endpoint="/trafficindex/city/roadrank/",
        service="web",
        responses=[response],
        data_time=iso(dt),
        record_count=len(rows),
        request_count=1,
        params={"cityCode": yz["city_code"], "roadtype": "11"},
        error=None if rows and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )


def fetch_area_list_yz(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    params = {
        "type": "3",
        "cityCode": yz["city_code"],
        "stdTag": "3,4,5,6",
        "top": "10",
        "index": "1",
    }
    response = ctx.web.get_json(
        "/trafficindex/overview/arealist", params, service="web"
    )
    payload = response["payload"]
    rows = _list_rows(payload)
    return JobResult(
        endpoint="/trafficindex/overview/arealist",
        service="web",
        responses=[response],
        data_time=iso(bucket_time(ctx.now, 5)),
        record_count=len(rows),
        request_count=1,
        params={"cityCode": yz["city_code"], "stdTag": "3,4,5,6", "top": "10"},
        error=None if rows and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )


def fetch_weather_yz(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    response = ctx.web.get_json(
        "/trafficindex/overview/weather",
        {"cityCode": yz["city_code"]},
        service="web",
    )
    payload = response["payload"]
    data = _data(payload) or {}
    return JobResult(
        endpoint="/trafficindex/overview/weather",
        service="web",
        responses=[response],
        data_time=iso(bucket_time(ctx.now, 5)),
        record_count=1 if data else 0,
        request_count=1,
        params={"cityCode": yz["city_code"]},
        error=None if data and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )


def fetch_predict_yz(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    response = ctx.web.get_json(
        "/trafficindex/predict/city",
        {"cityCode": yz["city_code"]},
        service="web",
    )
    payload = response["payload"]
    data = _data(payload) or {}
    return JobResult(
        endpoint="/trafficindex/predict/city",
        service="web",
        responses=[response],
        data_time=iso(bucket_time(ctx.now, 5)),
        record_count=len(data.get("by_day", {})) if isinstance(data, dict) else 0,
        request_count=1,
        params={"cityCode": yz["city_code"]},
        error=None if data and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )


def fetch_curvehistory_js(ctx: JobContext) -> JobResult:
    responses: list[dict[str, Any]] = []
    errors: list[str] = []
    total_rows = 0
    for city in ctx.cfg["jiangsu_cities"]:
        params = {"cityCode": city["code"], "peakType": "4"}
        try:
            response = ctx.web.get_json(
                "/trafficindex/city/curvehistory/", params, service="web"
            )
            responses.append(response)
            payload = response["payload"]
            if is_baidu_ok(payload):
                total_rows += len(_list_rows(payload))
            else:
                errors.append(f"{city['name']}: {payload.get('message')}")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{city['name']}: {exc}")

    dt = (ctx.now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return JobResult(
        endpoint="/trafficindex/city/curvehistory/",
        service="web",
        responses=responses,
        data_time=iso(dt),
        record_count=total_rows,
        request_count=len(ctx.cfg["jiangsu_cities"]),
        params={"peakType": "4", "cities": [c["name"] for c in ctx.cfg["jiangsu_cities"]]},
        error="; ".join(errors) if errors else None,
    )


def fetch_curvehistory_yz_peaks(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    responses: list[dict[str, Any]] = []
    errors: list[str] = []
    total_rows = 0
    for peak in ("2", "3", "4"):
        params = {"cityCode": yz["city_code"], "peakType": peak}
        try:
            response = ctx.web.get_json(
                "/trafficindex/city/curvehistory/", params, service="web"
            )
            responses.append(response)
            payload = response["payload"]
            if is_baidu_ok(payload):
                total_rows += len(_list_rows(payload))
            else:
                errors.append(f"peakType={peak}: {payload.get('message')}")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"peakType={peak}: {exc}")

    dt = (ctx.now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return JobResult(
        endpoint="/trafficindex/city/curvehistory/",
        service="web",
        responses=responses,
        data_time=iso(dt),
        record_count=total_rows,
        request_count=3,
        params={"cityCode": yz["city_code"], "peakTypes": ["2", "3", "4"]},
        error="; ".join(errors) if errors else None,
    )


def fetch_hisarealist_yz(ctx: JobContext) -> JobResult:
    yz = ctx.cfg["yangzhou"]
    day = (ctx.now - timedelta(days=1)).strftime("%Y%m%d")
    params = {
        "type": "3",
        "stdTag": "3,4,5,6",
        "cityCode": yz["city_code"],
        "index": "1",
        "startDay": day,
        "endDay": day,
    }
    response = ctx.web.get_json(
        "/trafficindex/overview/hisarealist", params, service="web"
    )
    payload = response["payload"]
    rows = _list_rows(payload)
    dt = (ctx.now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return JobResult(
        endpoint="/trafficindex/overview/hisarealist",
        service="web",
        responses=[response],
        data_time=iso(dt),
        record_count=len(rows),
        request_count=1,
        params={"cityCode": yz["city_code"], "day": day},
        error=None if rows and is_baidu_ok(payload) else f"空数据或状态异常: {payload.get('message')}",
    )
