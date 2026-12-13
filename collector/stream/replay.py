"""按修改时间重放采集器 raw 文件到 Kafka。"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

try:
    from .kafka_sender import KafkaSender
except ImportError:
    from kafka_sender import KafkaSender

BASE = Path(__file__).resolve().parent.parent
RAW = BASE / "data" / "raw"


def load_cfg() -> dict:
    cfg = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    local = BASE / "config.local.json"
    if local.exists():
        cfg.update(json.loads(local.read_text(encoding="utf-8")))
    return cfg


def raw_files(limit: int = 0, job: str = "", latest: bool = False) -> list[Path]:
    files = sorted(RAW.rglob("*.json.gz"), key=lambda p: p.stat().st_mtime)
    if job:
        files = [p for p in files if f"/{job}/" in p.as_posix()]
    if limit:
        files = files[-limit:] if latest else files[:limit]
    return files


def main() -> None:
    parser = argparse.ArgumentParser(description="重放 raw 文件到 Kafka")
    parser.add_argument("--limit", type=int, default=0, help="只发 N 个文件，0 表示全部")
    parser.add_argument("--job", default="", help="只发指定 job 的文件，例如 traffic_road_watch")
    parser.add_argument("--latest", action="store_true", help="与 --limit 配合，取最新的 N 个而不是最早的")
    parser.add_argument("--speed", type=float, default=10.0, help="每秒发送多少个文件")
    parser.add_argument("--dry-run", action="store_true", help="只列出文件，不发送")
    args = parser.parse_args()

    files = raw_files(args.limit, args.job, args.latest)
    if not files:
        raise SystemExit(f"没有找到 raw 文件：{RAW}")

    print(f"待发送 {len(files)} 个文件")
    for i, path in enumerate(files, 1):
        print(f"[{i}/{len(files)}] {path.relative_to(BASE)}")

    if args.dry_run:
        print("dry-run：未发送")
        return

    sender = KafkaSender(load_cfg())
    for i, path in enumerate(files, 1):
        envelope = sender.send_file(path)
        print(
            f"[{i}/{len(files)}] sent job={envelope.get('job')} "
            f"source={envelope.get('source')} "
            f"responses={envelope.get('response_count')}"
        )
        if args.speed > 0 and i < len(files):
            time.sleep(1.0 / args.speed)

    print(f"完成：{len(files)} 个文件已发送到 {sender.topic}")


if __name__ == "__main__":
    main()
