"""持续读取 collector.db 的新增 runs，把对应 raw 文件发送到 Kafka。"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from pathlib import Path

try:
    from .kafka_sender import KafkaSender
except ImportError:
    from kafka_sender import KafkaSender

BASE = Path(__file__).resolve().parent.parent
DB_PATH = BASE / "data" / "collector.db"
STATE_PATH = BASE / "data" / "forwarder_state.json"


def load_cfg() -> dict:
    cfg = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    local = BASE / "config.local.json"
    if local.exists():
        cfg.update(json.loads(local.read_text(encoding="utf-8")))
    return cfg


def load_state() -> dict:
    if STATE_PATH.exists():
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return {"last_id": int(state.get("last_id", 0))}
    return {"last_id": 0}


def save_state(state: dict) -> None:
    tmp = STATE_PATH.with_suffix(STATE_PATH.suffix + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, STATE_PATH)


def fetch_rows(conn: sqlite3.Connection, last_id: int, limit: int = 1000) -> list[tuple]:
    return conn.execute(
        """
        SELECT id, job, file_path
        FROM runs
        WHERE id > ?
          AND file_path IS NOT NULL
          AND (error IS NULL OR error = '')
        ORDER BY id
        LIMIT ?
        """,
        (last_id, limit),
    ).fetchall()


def main() -> None:
    parser = argparse.ArgumentParser(description="把 collector.db 的新增 raw 文件持续发送到 Kafka")
    parser.add_argument("--interval", type=float, default=5.0, help="没有新数据时的轮询间隔秒数")
    parser.add_argument(
        "--bootstrap-last",
        action="store_true",
        help="首次运行且没有 state 文件时，从当前最大 id 之后开始，只发新数据",
    )
    parser.add_argument("--once", action="store_true", help="只处理当前一批新数据后退出")
    parser.add_argument("--duration-min", type=float, default=0, help="运行指定分钟后自动退出，0 表示一直运行")
    args = parser.parse_args()

    deadline = time.time() + args.duration_min * 60 if args.duration_min > 0 else None

    if not DB_PATH.exists():
        raise SystemExit(f"collector.db 不存在：{DB_PATH}")

    state = load_state()
    if args.bootstrap_last and not STATE_PATH.exists():
        conn = sqlite3.connect(f"file:{DB_PATH.as_posix()}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT COALESCE(MAX(id), 0) FROM runs").fetchone()
            state["last_id"] = int(row[0])
            save_state(state)
            print(f"bootstrap last_id={state['last_id']}，只发送之后的新数据")
        finally:
            conn.close()
    elif args.bootstrap_last:
        print(f"state 已存在，忽略 --bootstrap-last，last_id={state['last_id']}")

    sender = KafkaSender(load_cfg())
    conn = sqlite3.connect(f"file:{DB_PATH.as_posix()}?mode=ro", uri=True)
    print(f"forwarder 启动：last_id={state['last_id']}，interval={args.interval}s，once={args.once}")
    try:
        while True:
            if deadline and time.time() >= deadline:
                print(f"到达运行时长 {args.duration_min:g} 分钟，退出：last_id={state['last_id']}")
                return

            rows = fetch_rows(conn, state["last_id"])
            if not rows:
                if args.once:
                    print("没有新数据")
                    return
                time.sleep(max(args.interval, 1.0))
                continue

            for row_id, job, rel_path in rows:
                path = BASE / rel_path
                if not path.exists():
                    print(f"文件不存在，暂停并等待重试：id={row_id} {path}")
                    break

                sender.send_file(path)
                state["last_id"] = int(row_id)
                save_state(state)
                print(f"sent id={row_id} job={job} file={path.name}")

            if args.once:
                return
            time.sleep(max(args.interval, 1.0))
    except KeyboardInterrupt:
        print(f"\n停止：last_id={state['last_id']}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
