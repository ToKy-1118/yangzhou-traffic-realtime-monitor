"""把采集器落盘的 .json.gz 原始信封发送到 Kafka。"""
from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

from confluent_kafka import Producer


class KafkaSendError(RuntimeError):
    """Kafka 发送失败。"""


class KafkaSender:
    def __init__(self, cfg: dict[str, Any]) -> None:
        kafka = cfg.get("kafka") or {}
        if not kafka.get("enabled", False):
            raise KafkaSendError("config 中 kafka.enabled 不是 true")
        bootstrap_servers = str(kafka.get("bootstrap_servers") or "").strip()
        if not bootstrap_servers:
            raise KafkaSendError("config 中 kafka.bootstrap_servers 为空")

        self.topic = str(kafka.get("topic", "traffic.raw"))
        self._delivery_errors: list[str] = []
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": str(kafka.get("client_id", "traffic-collector")),
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "gzip",
                "linger.ms": 50,
                "message.timeout.ms": 10000,
            }
        )

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self._delivery_errors.append(
                f"{err}: topic={msg.topic()} partition={msg.partition()}"
            )

    def send_file(self, path: str | Path) -> dict[str, Any]:
        """读取一个 raw 文件，解压后作为一条 JSON 消息发送。"""
        path = Path(path)
        with gzip.open(path, "rt", encoding="utf-8") as f:
            envelope = json.load(f)
        if not isinstance(envelope, dict):
            raise KafkaSendError(f"{path.name}: 文件内容不是 JSON 对象")

        envelope["schema_version"] = "1.0"
        for key in ("job", "cycle_time", "data_time", "responses"):
            if key not in envelope:
                raise KafkaSendError(f"{path.name}: 缺少字段 {key}")

        value = json.dumps(envelope, ensure_ascii=False, separators=(",", ":"))
        self._delivery_errors.clear()
        self.producer.produce(
            self.topic,
            key=str(envelope["job"]).encode("utf-8"),
            value=value.encode("utf-8"),
            on_delivery=self._on_delivery,
        )
        self.producer.poll(0)

        remaining = self.producer.flush(10)
        if remaining:
            raise KafkaSendError(f"{path.name}: {remaining} 条消息未在 10 秒内确认")
        if self._delivery_errors:
            raise KafkaSendError(f"{path.name}: " + "; ".join(self._delivery_errors))
        return envelope
