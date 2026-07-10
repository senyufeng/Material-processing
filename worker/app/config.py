"""Configuration loader — reads /shared/config.json or env vars."""
import json
import os
from pathlib import Path

CONFIG_PATHS = [
    Path("/shared/config.json"),
    Path(os.path.dirname(__file__)).parent.parent / "shared" / "config.json",
    Path("shared/config.json"),
    Path("config.json"),
]

DEFAULT_CONFIG = {
    "source_roots": ["/data/sources"],
    "output_root": "/data/output",
    "delay_between_items_ms": 2000,
    "retry_max": 3,
    "auto_scan_enabled": True,
    "auto_scan_interval_minutes": 30,
    "log_retention_days": 30,
    "vlm": {
        "api_key": "", "model": "Qwen/Qwen3-VL-30B-A3B-Instruct",
        "base_url": "https://api.siliconflow.cn/v1",
        "max_tokens": 1200, "temperature": 0.1,
        "prompt_stage1": "判断口播+穿搭", "prompt_stage2": "内容理解",
    },
    "asr": {
        "app_id": "", "access_token": "", "secret_key": "",
        "resource_id": "volc.bigasr.auc_turbo",
    },
    "embedding": {
        "enabled": False,
        "api_key": "",
        "model": "BAAI/bge-m3",
        "base_url": "https://api.siliconflow.cn/v1",
        "timeout_sec": 60,
        "query_top_k": 80,
        "similarity_threshold": 0.28,
    },
    "video_extensions": [".mp4", ".mov", ".avi", ".mkv", ".webm", ".m4v",
                         ".MP4", ".MOV", ".M4V"],
    "image_extensions": [".jpg", ".jpeg", ".png", ".JPG", ".JPEG", ".PNG",
                         ".heic", ".HEIC"],
    "frame_short_max": 5, "frame_threshold_sec": 5,
    "frame_rate_per_sec": 1, "frame_max_total": 30,
}


def load_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    for p in CONFIG_PATHS:
        if p.exists():
            with open(p, "r", encoding="utf-8") as f:
                _deep_merge(cfg, json.load(f))
            break

    # Env var overrides
    for key in ("VLM_API_KEY", "VLM_MODEL", "VLM_BASE_URL"):
        if os.environ.get(key):
            cfg["vlm"][key.lower().replace("vlm_", "")] = os.environ[key]
    for key in ("ASR_APP_ID", "ASR_ACCESS_TOKEN", "ASR_SECRET_KEY", "ASR_RESOURCE_ID"):
        env = key.replace("ASR_", "").lower()
        if os.environ.get(key):
            cfg["asr"][env] = os.environ[key]
    for key in ("EMBEDDING_API_KEY", "EMBEDDING_MODEL", "EMBEDDING_BASE_URL"):
        env = key.replace("EMBEDDING_", "").lower()
        if os.environ.get(key):
            cfg["embedding"][env] = os.environ[key]
    if os.environ.get("EMBEDDING_ENABLED"):
        cfg["embedding"]["enabled"] = os.environ["EMBEDDING_ENABLED"].lower() in ("1", "true", "yes", "on")
    if os.environ.get("SOURCE_ROOTS"):
        cfg["source_roots"] = [s.strip() for s in os.environ["SOURCE_ROOTS"].split(",")]
    if os.environ.get("OUTPUT_ROOT"):
        cfg["output_root"] = os.environ["OUTPUT_ROOT"]
    if os.environ.get("DELAY_MS"):
        cfg["delay_between_items_ms"] = int(os.environ["DELAY_MS"])

    return cfg


def _deep_merge(base: dict, override: dict) -> None:
    for k, v in override.items():
        if k in base and isinstance(base[k], dict) and isinstance(v, dict):
            _deep_merge(base[k], v)
        else:
            base[k] = v
