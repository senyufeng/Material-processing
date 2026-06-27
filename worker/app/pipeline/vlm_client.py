"""VLM client — OpenAI-compatible API (SiliconFlow)."""
import json, re
import httpx
from ..config import load_config
from ..utils.log import info, error


def strip_json_fence(text: str) -> str:
    t = (text or "").strip()
    t = re.sub(r"^```(?:json)?\s*\n?", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\n?\s*```\s*$", "", t)
    return t.strip()


def normalize_vlm_output(content: str) -> dict:
    raw = strip_json_fence(content)
    try:
        return {"ok": True, "result": json.loads(raw), "raw": raw}
    except json.JSONDecodeError:
        return {"ok": False, "result": None, "raw": raw, "error": "not valid JSON"}


async def classify_frames(frame_data_urls: list[str], prompt: str,
                          extra_opts: dict | None = None) -> dict:
    cfg = load_config()
    v = cfg["vlm"]
    if not v.get("api_key"):
        raise RuntimeError("VLM api_key not configured")

    opts = extra_opts or {}
    model = opts.get("model", v.get("model", "Qwen/Qwen3-VL-30B-A3B-Instruct"))
    base_url = v.get("base_url", "https://api.siliconflow.cn/v1").rstrip("/")
    max_tokens = opts.get("max_tokens", v.get("max_tokens", 1200))
    temperature = opts.get("temperature", v.get("temperature", 0.1))

    content_parts = [{"type": "text", "text": prompt}]
    for url in frame_data_urls:
        content_parts.append({"type": "image_url", "image_url": {"url": url}})

    async with httpx.AsyncClient(timeout=180) as client:
        resp = await client.post(
            f"{base_url}/chat/completions",
            headers={"Authorization": f"Bearer {v['api_key']}",
                     "Content-Type": "application/json"},
            json={"model": model, "temperature": temperature,
                  "max_tokens": max_tokens,
                  "messages": [
                      {"role": "system", "content": "你是一个严谨的信息抽取器。只输出裸 JSON。"},
                      {"role": "user", "content": content_parts},
                  ]},
        )
        if resp.status_code != 200:
            error(f"VLM API {resp.status_code}: {resp.text[:300]}")
            return {"ok": False, "error": f"HTTP {resp.status_code}"}

        data = resp.json()
        choice = (data.get("choices") or [{}])[0]
        content = (choice.get("message") or {}).get("content", "")
        info(f"VLM done: model={model}")
        return {
            "ok": True,
            "model": model,
            "usage": data.get("usage"),
            "normalized": normalize_vlm_output(content),
        }