"""查看采集器落盘的 .json.gz 原始文件。

用法：
    python peek.py                          # 最新一个文件
    python peek.py --job city_list          # 某个任务的最新文件
    python peek.py --job traffic_road_watch # 最新道路 API 文件
    python peek.py --file <路径>            # 指定文件
    python peek.py --full                   # 打印完整 JSON
"""
from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path
from typing import Any

BASE = Path(__file__).resolve().parent / "data" / "raw"


def resolve_file(value: str) -> Path:
    """兼容三种写法：绝对路径、相对当前目录、相对 collector 目录。"""
    p = Path(value)
    if p.is_absolute():
        return p
    candidates = [
        Path.cwd() / p,
        Path(__file__).resolve().parent / p,
        BASE / p,
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[0]


def latest_file(job: str | None) -> Path:
    files = sorted(BASE.rglob("*.gz"), key=lambda p: p.stat().st_mtime)
    if job:
        files = [p for p in files if f"/{job}/" in p.as_posix()]
    if not files:
        raise SystemExit(f"没有找到 .gz 文件：{BASE}" + (f"（job={job}）" if job else ""))
    return files[-1]


def preview(value: Any, limit: int = 2000) -> str:
    text = json.dumps(value, ensure_ascii=False, indent=2)
    if len(text) <= limit:
        return text
    return text[:limit] + f"\n...（已截断，完整内容加 --full，共 {len(text)} 字符）"


def main() -> None:
    parser = argparse.ArgumentParser(description="查看 .json.gz 原始采集文件")
    parser.add_argument("--job", help="只看某个任务，如 city_list")
    parser.add_argument("--file", help="指定 .gz 文件路径")
    parser.add_argument("--full", action="store_true", help="打印完整 JSON")
    parser.add_argument("--limit", type=int, default=2000, help="预览字符数，默认 2000")
    args = parser.parse_args()

    path = resolve_file(args.file) if args.file else latest_file(args.job)
    if not path.exists():
        raise SystemExit(
            f"文件不存在：{path}\n"
            f"当前目录：{Path.cwd()}\n"
            "提示：在 collector 目录运行，或直接给 .gz 的绝对路径。"
        )

    with gzip.open(path, "rt", encoding="utf-8") as fh:
        data = json.load(fh)

    print(f"文件: {path}")
    print(f"大小: {path.stat().st_size:,} bytes（压缩后）")
    print(f"任务: {data.get('job')} | 来源: {data.get('source')}")
    print(f"周期: {data.get('cycle_time')} | 数据时刻: {data.get('data_time')} | 采集时刻: {data.get('ingest_time')}")
    print(f"参数: {json.dumps(data.get('params', {}), ensure_ascii=False)}")
    responses = data.get("responses", [])
    print(f"响应数: {len(responses)}")
    for i, response in enumerate(responses, 1):
        payload = response.get("payload", {})
        print(f"\n[{i}] HTTP {response.get('http_status')} | attempts={response.get('attempts')} | status={payload.get('status')} | {payload.get('message')}")
        target = data if args.full else payload
        print(preview(target, limit=10**9 if args.full else args.limit))


if __name__ == "__main__":
    main()
