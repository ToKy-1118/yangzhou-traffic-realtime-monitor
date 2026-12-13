"""配置加载：config.json 为默认配置，config.local.json 覆盖敏感项（AK、Cookie）。"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent.parent


def _deep_update(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            _deep_update(base[key], value)
        else:
            base[key] = value
    return base


def load_config() -> dict[str, Any]:
    with (BASE_DIR / "config.json").open("r", encoding="utf-8") as f:
        cfg = json.load(f)

    local_path = BASE_DIR / "config.local.json"
    if local_path.exists():
        with local_path.open("r", encoding="utf-8") as f:
            _deep_update(cfg, json.load(f))

    cfg["_base_dir"] = str(BASE_DIR)
    cfg["_data_dir"] = str(BASE_DIR / cfg["storage"]["data_dir"])
    cfg["_manifest_db"] = str(BASE_DIR / cfg["storage"]["manifest_db"])
    return cfg


def has_valid_ak(cfg: dict[str, Any]) -> bool:
    ak = (cfg.get("lbs", {}).get("ak") or "").strip()
    return bool(ak) and "请填写" not in ak and "your" not in ak.lower()


def has_valid_sk(cfg: dict[str, Any]) -> bool:
    sk = (cfg.get("lbs", {}).get("sk") or "").strip()
    return bool(sk) and "请填写" not in sk and "your" not in sk.lower()
