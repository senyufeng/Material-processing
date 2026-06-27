"""ASR client — Volcengine v3 flash."""
import base64, json, uuid
import httpx
from ..config import load_config
from ..utils.log import info, error


async def transcribe_audio(audio_path: str) -> dict | None:
    cfg = load_config()
    a = cfg["asr"]
    if not a.get("app_id") or not a.get("access_token"):
        raise RuntimeError("ASR config incomplete")

    with open(audio_path, "rb") as f:
        audio_bytes = f.read()

    url = "https://openspeech.bytedance.com/api/v3/auc/bigmodel/recognize/flash"
    headers = {
        "X-Api-App-Key": a["app_id"],
        "X-Api-Access-Key": a["access_token"],
        "X-Api-Resource-Id": a.get("resource_id", "volc.bigasr.auc_turbo"),
        "X-Api-Request-Id": str(uuid.uuid4()),
        "Content-Type": "application/json",
    }
    payload = {
        "user": {"uid": a["app_id"]},
        "audio": {"data": base64.b64encode(audio_bytes).decode("ascii")},
        "request": {"model_name": "bigmodel", "enable_itn": True, "enable_punc": True},
    }

    async with httpx.AsyncClient(timeout=120) as client:
        resp = await client.post(url, headers=headers, json=payload)
        status_code = resp.headers.get("X-Api-Status-Code", "")
        if status_code == "20000003":
            return {"result": {"text": "", "utterances": []}}
        if status_code != "20000000":
            error(f"ASR failed: status={status_code}, body={resp.text[:300]}")
            return None
        data = resp.json()
        info(f"ASR done: {len(data.get('result',{}).get('utterances',[]) or [])} segments")
        return data


def extract_transcript(raw: dict) -> str:
    inner = raw.get("result", raw)
    utts = inner.get("utterances") or inner.get("sentences") or []
    if not utts:
        return inner.get("text", "")
    return "".join(str(s.get("text", "")) for s in utts)