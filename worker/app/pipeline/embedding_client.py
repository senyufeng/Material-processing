"""Embedding client for OpenAI-compatible /embeddings APIs."""
import httpx
from ..config import load_config


async def embed_text(text: str) -> list[float] | None:
    cfg = load_config()
    e = cfg.get("embedding", {})
    if not e.get("enabled"):
        return None
    if not e.get("api_key"):
        raise RuntimeError("Embedding api_key not configured")

    payload = {
        "model": e.get("model", "BAAI/bge-m3"),
        "input": text,
    }
    base_url = e.get("base_url", "https://api.siliconflow.cn/v1").rstrip("/")
    timeout = float(e.get("timeout_sec", 60))
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.post(
            f"{base_url}/embeddings",
            headers={
                "Authorization": f"Bearer {e['api_key']}",
                "Content-Type": "application/json",
            },
            json=payload,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"Embedding API HTTP {resp.status_code}: {resp.text[:300]}")
        data = resp.json()
        items = data.get("data") or []
        if not items:
            return None
        vec = items[0].get("embedding")
        if not isinstance(vec, list):
            return None
        return [float(x) for x in vec]
