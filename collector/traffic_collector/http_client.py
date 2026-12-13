"""HTTP 客户端：会话复用、限速、重试、非 JSON 响应识别。"""
from __future__ import annotations

import hashlib
import time
import urllib.parse
from typing import Any
from urllib.parse import urlencode

import requests

# 百度 SN 签名允许保留的字符（官方 Python 示例）
# 注意：逗号不能放进 safe；requests 会把 location 里的逗号编码成 %2C，
# 若签名时保留逗号，逆地理编码会返回 211 SN 校验失败。
_BAIDU_SN_SAFE = "/:=&?#+!$;'@()*[]"


def baidu_sn(path: str, params: list[tuple[str, Any]], sk: str) -> str:
    """百度地图 Web 服务 SN 签名。

    对应官方示例：path?k1=v1&k2=v2 + sk，先按 safe 字符集 quote，
    再 quote_plus，最后 md5。参数顺序必须与最终请求 URL 中的顺序一致。
    """
    query = "&".join(f"{key}={value}" for key, value in params)
    whole = f"{path}?{query}{sk}"
    encoded = urllib.parse.quote(whole, safe=_BAIDU_SN_SAFE)
    return hashlib.md5(urllib.parse.quote_plus(encoded).encode("utf-8")).hexdigest()


class CollectorHttpError(RuntimeError):
    pass


class RateLimiter:
    """单进程内简单限速：qps 为每秒请求数。"""

    def __init__(self, qps: float) -> None:
        self.min_interval = 1.0 / max(qps, 0.1)
        self._last = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        delta = now - self._last
        if delta < self.min_interval:
            time.sleep(self.min_interval - delta)
        self._last = time.monotonic()


def _safe_params(params: dict[str, Any] | None) -> dict[str, str]:
    """落盘/入库前去掉 AK、SN 等敏感参数。"""
    if not params:
        return {}
    return {
        str(k): str(v)
        for k, v in params.items()
        if str(k).lower() not in {"ak", "sn", "cookie"}
    }


class HttpClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout_sec: float = 20,
        retries: int = 3,
        retry_backoff_sec: list[float] | None = None,
        qps: float = 1.0,
        user_agent: str | None = None,
        accept_language: str | None = None,
        cookie: str | None = None,
        referer: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_sec = timeout_sec
        self.retries = max(1, int(retries))
        self.retry_backoff_sec = retry_backoff_sec or [1, 3, 6]
        self.limiter = RateLimiter(qps)
        self.session = requests.Session()
        headers = {
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": accept_language or "zh-CN,zh;q=0.9",
        }
        if user_agent:
            headers["User-Agent"] = user_agent
        if referer:
            headers["Referer"] = referer
        if cookie:
            headers["Cookie"] = cookie
        self.session.headers.update(headers)

    def get_json(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        service: str = "unknown",
    ) -> dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        safe = _safe_params(params)
        last_error: Exception | None = None

        for attempt in range(self.retries):
            self.limiter.wait()
            try:
                response = self.session.get(url, params=params, timeout=self.timeout_sec)
                if response.status_code == 429 or response.status_code >= 500:
                    raise CollectorHttpError(
                        f"HTTP {response.status_code} from {path}"
                    )
                response.raise_for_status()
                try:
                    payload = response.json()
                except ValueError as exc:
                    snippet = response.text[:200].replace("\n", " ")
                    raise CollectorHttpError(
                        f"非 JSON 响应 {path}: {snippet}"
                    ) from exc
                return {
                    "service": service,
                    "path": path,
                    "url": url,
                    "params": safe,
                    "http_status": response.status_code,
                    "attempts": attempt + 1,
                    "payload": payload,
                }
            except (requests.Timeout, requests.ConnectionError, CollectorHttpError) as exc:
                last_error = exc
                if attempt < self.retries - 1:
                    delay = self.retry_backoff_sec[min(attempt, len(self.retry_backoff_sec) - 1)]
                    time.sleep(delay)
                continue

        query = urlencode(safe)
        raise CollectorHttpError(
            f"请求失败 {path}?{query}；最后一次错误：{last_error}"
        )


def is_baidu_ok(payload: dict[str, Any]) -> bool:
    """百度接口正常状态：status 为 0。"""
    try:
        return int(payload.get("status", 0)) == 0
    except (TypeError, ValueError):
        return False
