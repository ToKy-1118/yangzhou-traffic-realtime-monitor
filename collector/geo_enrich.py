"""重点区域逆地理编码补全。

读取最新 area_list_yz 的 centerPoint，调用百度全球逆地理编码
`/reverse_geocoding/v3/`，把经纬度补成“市/区县/乡镇/道路”地址，
结果写入 data/analysis/area_list_yz_geo.json，并保留原始响应。

地址不会每 5 分钟变化，所以本任务按需或每日一次即可，
不放进实时采集链路。用法：

    python geo_enrich.py
    python geo_enrich.py --force   # 忽略缓存，重新请求
"""
from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path
from typing import Any

from traffic_collector.http_client import HttpClient, baidu_sn
from traffic_collector.settings import has_valid_ak, load_config
from traffic_collector.storage import Manifest, RawStore, iso, now_cst

ENDPOINT = "/reverse_geocoding/v3/"


def latest_area_file(data_dir: Path) -> Path:
    files = sorted((data_dir / "raw" / "baidu_web" / "area_list_yz").rglob("*.json.gz"))
    if not files:
        raise FileNotFoundError("没有 area_list_yz 原始文件，请先运行 python run.py --once --only area_list_yz")
    return files[-1]


def load_area_envelope(path: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        envelope = json.load(f)
    responses = envelope.get("responses", [])
    payload = responses[0].get("payload", {}) if responses else {}
    areas = payload.get("data", [])
    if not isinstance(areas, list):
        areas = []
    return envelope, areas


def split_center(center: str) -> tuple[str, str]:
    """area_list_yz 的 centerPoint 是“经度,纬度”，逆地理编码要“纬度,经度”。"""
    parts = [item.strip() for item in str(center).split(",")]
    if len(parts) != 2:
        raise ValueError(f"centerPoint 格式不对：{center!r}")
    lng, lat = parts
    return lat, lng


def geocode_one(
    client: HttpClient,
    ak: str,
    sk: str,
    lat: str,
    lng: str,
) -> dict[str, Any]:
    ordered: list[tuple[str, Any]] = [
        ("ak", ak),
        ("output", "json"),
        ("coordtype", "wgs84ll"),
        ("extensions_poi", "0"),
        ("extensions_town", "true"),
        ("location", f"{lat},{lng}"),
    ]
    if sk:
        ordered.append(("sn", baidu_sn(ENDPOINT, ordered, sk)))
    return client.get_json(ENDPOINT, dict(ordered), service="geocode")


def main() -> None:
    parser = argparse.ArgumentParser(description="重点区域经纬度逆地理编码")
    parser.add_argument("--force", action="store_true", help="忽略已有缓存，重新请求")
    args = parser.parse_args()

    cfg = load_config()
    if not has_valid_ak(cfg):
        raise SystemExit("AK 未配置：请在 config.local.json 填写 lbs.ak")

    out_path = Path(cfg["_data_dir"]) / "analysis" / "area_list_yz_geo.json"
    if out_path.exists() and not args.force:
        print(f"已存在：{out_path}（加 --force 可重新请求）")
        return

    source_file = latest_area_file(Path(cfg["_data_dir"]))
    area_envelope, areas = load_area_envelope(source_file)
    if not areas:
        raise SystemExit(f"area_list_yz 没有数据：{source_file}")

    ak = cfg["lbs"]["ak"].strip()
    sk = (cfg["lbs"].get("sk") or "").strip()
    client = HttpClient(cfg["lbs"]["base_url"], qps=cfg["request"]["api_qps"])

    responses: list[dict[str, Any]] = []
    rows: list[dict[str, Any]] = []
    errors: list[str] = []
    for area in areas:
        name = str(area.get("areaName") or "")
        center = str(area.get("centerPoint") or "")
        try:
            lat, lng = split_center(center)
            response = geocode_one(client, ak, sk, lat, lng)
            responses.append(response)
            payload = response.get("payload", {})
            result = payload.get("result") or {}
            component = result.get("addressComponent") or {}
            status = int(payload.get("status", -1))
            if status != 0:
                errors.append(f"{name}: {payload.get('message') or status}")
            rows.append(
                {
                    "areaId": area.get("areaId"),
                    "areaName": name,
                    "districtName": area.get("districtName"),
                    "centerPoint": center,
                    "lat": lat,
                    "lng": lng,
                    "status": status,
                    "formattedAddress": result.get("formatted_address"),
                    "province": component.get("province"),
                    "city": component.get("city"),
                    "district": component.get("district"),
                    "town": component.get("town"),
                    "street": component.get("street"),
                    "addressComponent": component,
                    "request": response.get("params"),
                }
            )
        except Exception as exc:  # noqa: BLE001 - 单点失败不影响其他点位
            errors.append(f"{name}: {exc}")

    now = now_cst()
    cycle_time = now.replace(second=0, microsecond=0)
    data_time = iso(cycle_time)
    source_data_time = str(area_envelope.get("data_time") or "")
    params = {
        "source_job": "area_list_yz",
        "source_data_time": source_data_time,
        "coordtype": "wgs84ll",
    }
    store = RawStore(cfg["_base_dir"], cfg["_data_dir"])
    manifest = Manifest(cfg["_manifest_db"])
    file_path = None
    if responses:
        file_path = store.save_job(
            "area_geocode_yz",
            "baidu_lbs",
            cycle_time=cycle_time,
            data_time=data_time,
            ingest_time=now,
            params=params,
            responses=responses,
        )
    manifest.record(
        cycle_id=iso(cycle_time),
        job="area_geocode_yz",
        source="baidu_lbs",
        service="geocode",
        endpoint=ENDPOINT,
        params=params,
        data_time=data_time,
        ingest_time=now,
        http_status=200 if responses else 0,
        record_count=len(rows),
        request_count=sum(int(item.get("attempts", 1)) for item in responses),
        file_path=file_path,
        duration_ms=0,
        error="; ".join(errors) if errors else None,
    )
    manifest.close()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps(
            {
                "generated_at": iso(now),
                "source_file": str(source_file),
                "endpoint": ENDPOINT,
                "coordtype": "wgs84ll",
                "count": len(rows),
                "areas": rows,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"已输出：{out_path}（{len(rows)} 个点位）")
    if file_path:
        print(f"原始响应：{file_path}")
    if errors:
        print("部分点位失败：" + "; ".join(errors))


if __name__ == "__main__":
    main()
