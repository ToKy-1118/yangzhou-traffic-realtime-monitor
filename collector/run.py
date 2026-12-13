"""采集器入口。

用法：
  python run.py --list-jobs
  python run.py --once                      # 所有任务各跑一次（API 无 AK 会自动跳过）
  python run.py --once --only city_list,district_rank_yz
  python run.py                             # 常驻调度
  python run.py --duration-min 60           # 只跑 60 分钟后自动退出
  python run.py --analyze                   # 汇总已采集数据
"""
from __future__ import annotations

import argparse
import logging
import logging.handlers
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from traffic_collector.settings import load_config  # noqa: E402


def setup_logging(data_dir: str) -> None:
    logger = logging.getLogger("collector")
    if logger.handlers:
        return
    logger.setLevel(logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
    )
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    logger.addHandler(console)

    log_dir = Path(data_dir) / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    file_handler = logging.handlers.RotatingFileHandler(
        log_dir / "collector.log",
        maxBytes=5 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)


def parse_only(value: str | None) -> set[str] | None:
    if not value:
        return None
    return {item.strip() for item in value.split(",") if item.strip()}


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    parser = argparse.ArgumentParser(description="百度交通拥堵数据采集器")
    parser.add_argument("--once", action="store_true", help="所有任务各跑一次后退出")
    parser.add_argument("--only", type=str, default=None, help="只跑指定任务，逗号分隔")
    parser.add_argument("--analyze", action="store_true", help="汇总已采集数据")
    parser.add_argument("--list-jobs", action="store_true", help="列出配置中的任务")
    parser.add_argument("--duration-min", type=int, default=None, help="常驻调度运行指定分钟后自动退出")
    args = parser.parse_args()

    cfg = load_config()
    setup_logging(cfg["_data_dir"])

    if args.list_jobs:
        for name, spec in cfg["jobs"].items():
            print(f"{name:24s} {spec}")
        return 0

    if args.analyze:
        from traffic_collector.analyze import run_analysis

        run_analysis(cfg)
        return 0

    only = parse_only(args.only)
    if args.once:
        from traffic_collector.scheduler import run_once

        run_once(only)
        return 0

    from traffic_collector.scheduler import run_forever

    run_forever(only, duration_min=args.duration_min)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
