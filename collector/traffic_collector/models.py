"""采集任务的数据结构。"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from .http_client import HttpClient
from .storage import Manifest, RawStore


@dataclass
class JobContext:
    cfg: dict[str, Any]
    web: HttpClient
    lbs: HttpClient
    store: RawStore
    manifest: Manifest
    now: datetime


@dataclass
class JobResult:
    endpoint: str
    service: str
    responses: list[dict[str, Any]] = field(default_factory=list)
    data_time: str = ""
    record_count: int = 0
    request_count: int = 0
    params: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    skipped: bool = False
