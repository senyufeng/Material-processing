#!/usr/bin/env python3
"""Pipeline Console — FastAPI + SSE + config + materials + search.

This is the WEB container.  The WORKER container runs independently
(main.py daemon).  They communicate through shared files:

  /shared/stop.signal   ← web creates → worker exits after current file
  /shared/status.json   ← worker writes → web reads
  /shared/config.json   ← web writes → worker re-reads each cycle
  /data/output/index.json ← worker writes → web reads for browse / search
  /data/output/pipeline.log ← worker writes → web reads for log display

No subprocess management — the two containers are fully decoupled.
"""
import asyncio, json, os, re, sys, time
from collections import Counter
from pathlib import Path

from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

# Ensure web container can import scanner (same dir as this file)
sys.path.insert(0, str(Path(__file__).parent))
from app.scanner import scan_all
from app.config import load_config as _load_cfg

app = FastAPI(title="Material Pipeline Console")

PROJECT_DIR = Path(__file__).parent
OUTPUT_ROOT = Path(os.environ.get("PIPELINE_OUTPUT", "/data/output"))
SHARED_DIR   = Path(os.environ.get("SHARED_DIR", "/shared"))
STATIC_DIR   = PROJECT_DIR / "static"
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

STOP_SIGNAL = SHARED_DIR / "stop.signal"
STATUS_FILE = SHARED_DIR / "status.json"
CONFIG_FILE = SHARED_DIR / "config.json"
MIGRATE_SIGNAL = SHARED_DIR / "migrate.signal"


# ═══════════════════════════════════════════════════════════════════════════
# ── helpers ────────────────────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

def _read_json(path: str) -> dict | None:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _save_json(path: str | Path, data: dict):
    os.makedirs(os.path.dirname(str(path)), exist_ok=True)
    with open(str(path), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


async def _read_text_thread(path: str) -> str | None:
    loop = asyncio.get_running_loop()
    def _read():
        p = Path(path)
        if p.exists():
            return p.read_text(encoding="utf-8", errors="replace")
        return None
    return await loop.run_in_executor(None, _read)


async def _read_json_thread(path: str) -> dict | None:
    loop = asyncio.get_running_loop()
    def _read():
        return _read_json(path)
    return await loop.run_in_executor(None, _read)


def _guess_video_type(path: str) -> str:
    ext = Path(path).suffix.lower()
    return {
        ".mp4": "video/mp4", ".mov": "video/quicktime",
        ".avi": "video/x-msvideo", ".mkv": "video/x-matroska",
        ".webm": "video/webm", ".m4v": "video/mp4",
    }.get(ext, "video/mp4")


def _touch(path: Path):
    """Create an empty file atomically."""
    os.makedirs(path.parent, exist_ok=True)
    path.touch()


def _rm(path: Path):
    try:
        path.unlink(missing_ok=True)
    except Exception:
        pass


def get_config() -> dict:
    return _load_cfg()


def _is_running() -> bool:
    """Worker is running if stop.signal is absent (and worker writes status)."""
    # If stop.signal exists, worker has been told to stop (or is stopping).
    # If status.json exists and was updated recently, worker is alive.
    if STOP_SIGNAL.exists():
        return False
    s = STATUS_FILE
    if not s.exists():
        return False
    try:
        age = time.time() - s.stat().st_mtime
        return age < 120  # stale if no update for 2 minutes
    except Exception:
        return False


# ═══════════════════════════════════════════════════════════════════════════
# ── status ─────────────────────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

_PROGRESS_RE = re.compile(r"\[(\d+)/(\d+)\]\s*(.+?)\s*\(")
_RESULT_RE  = re.compile(r"→\s*(.+)")


def _parse_progress(logs: list[str]) -> dict:
    out = {"current_file": None, "progress": None, "current_phase": None,
           "last_result": None}
    if not logs:
        return out
    for line in reversed(logs):
        m = _PROGRESS_RE.search(line)
        if m:
            out["current_file"] = m.group(3).strip()
            out["progress"] = {"index": int(m.group(1)), "total": int(m.group(2))}
            break
    for line in reversed(logs):
        if "Stage1:" in line:   out["current_phase"] = "Stage1 口播判定"; break
        if "ASR:" in line:      out["current_phase"] = "ASR 语音转写"; break
        if "Stage2:" in line:   out["current_phase"] = "Stage2 内容理解"; break
    for line in reversed(logs):
        m = _RESULT_RE.search(line)
        if m:
            out["last_result"] = m.group(1).strip(); break
    return out


async def get_status() -> dict:
    log_path = OUTPUT_ROOT / "pipeline.log"
    logs = []
    if log_path.exists():
        loop = asyncio.get_running_loop()
        logs = await loop.run_in_executor(None, lambda: [
            l.strip() for l in open(log_path, "r", encoding="utf-8",
                                    errors="replace").readlines()[-50:]
        ])

    parsed = _parse_progress(logs)
    running = _is_running()

    # Read worker status for extra fields
    worker_status = await _read_json_thread(str(STATUS_FILE)) or {}

    records = await _read_json_thread(str(OUTPUT_ROOT / "index.json")) or []
    c = Counter(r.get("stage", "unknown") for r in records)

    # Pending = new + in-progress (stage1_done, talking_head)
    pending = c.get("new", 0) + c.get("stage1_done", 0) + c.get("talking_head", 0)

    cfg = get_config()
    return {
        "total": len(records),
        "videos": sum(1 for r in records if r["type"] == "video"),
        "images": sum(1 for r in records if r["type"] == "image"),
        "processed": c.get("asr_done", 0) + c.get("content_done", 0) + c.get("done", 0) + c.get("image", 0),
        "stage_new": c.get("new", 0),
        "pending": pending,
        "asr_done": c.get("asr_done", 0),
        "content_done": c.get("content_done", 0),
        "done": c.get("done", 0),
        "abandoned": c.get("abandoned", 0) + c.get("config_needed", 0),
        "config_needed": c.get("config_needed", 0),
        "stage_counts": dict(c.most_common()),
        "recent_logs": logs,
        "running": running,
        "current_phase": worker_status.get("phase") or parsed["current_phase"],
        "current_file": worker_status.get("file") or parsed["current_file"],
        "progress": parsed["progress"],
        "last_result": parsed["last_result"],
        "delay_ms": cfg.get("delay_between_items_ms", 2000),
        "auto_scan_enabled": cfg.get("auto_scan_enabled", True),
        "auto_scan_interval_minutes": cfg.get("auto_scan_interval_minutes", 30),
    }


# ═══════════════════════════════════════════════════════════════════════════
# ── launch / stop (file-signal pattern) ────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

async def trigger_scan():
    """Run incremental scan directly in web container."""
    loop = asyncio.get_running_loop()

    def _do_scan():
        out = get_config().get("output_root", "/data/output")
        idx_path = os.path.join(out, "index.json")
        # Delete stale index with Windows paths
        if os.path.exists(idx_path):
            try:
                with open(idx_path, "r", encoding="utf-8") as f:
                    old = json.load(f)
                # If old index has Windows paths, nuke it
                if old and old[0].get("path", "").startswith(("Z:\\", "z:\\")):
                    os.remove(idx_path)
            except Exception:
                pass
        records = scan_all()
        os.makedirs(out, exist_ok=True)
        slim = [{
            "file_id": r["file_id"], "filename": r["filename"],
            "path": r["path"], "type": r["type"],
            "source_dir": r["source_dir"], "stage": r["stage"],
            "is_talking_head": r.get("is_talking_head"),
            "clothing": r.get("clothing"), "error": r.get("error"),
        } for r in records]
        with open(idx_path, "w", encoding="utf-8") as f:
            json.dump(slim, f, ensure_ascii=False, indent=2)
        return len(records)

    count = await loop.run_in_executor(None, _do_scan)
    return {"ok": True, "message": f"扫描完成: {count} 条"}


@app.post("/api/run/start")
async def start_processing():
    """Clear stop signal so worker daemon can begin processing."""
    _rm(STOP_SIGNAL)
    _save_json(STATUS_FILE, {"running": True, "phase": None,
                             "file": None, "ts": time.time()})
    return {"ok": True, "message": "已启动处理"}


@app.post("/api/run/stop")
async def stop_processing():
    """Create stop.signal — worker checks between files and exits."""
    if not _is_running():
        _touch(STOP_SIGNAL)  # clean up any stale signal
        return {"ok": True, "message": "已发送停止信号"}
    _touch(STOP_SIGNAL)
    _save_json(STATUS_FILE, {"running": False, "phase": "stopping",
                             "file": None, "ts": time.time()})
    return {"ok": True, "message": "已发送停止信号"}


@app.post("/api/migrate/start")
async def migrate_start():
    """Create migrate.signal — worker daemon picks it up and runs migrate.py."""
    _touch(MIGRATE_SIGNAL)
    return {"ok": True, "message": "迁移信号已发送，Worker 正在处理…"}


@app.get("/api/migrate/status")
async def migrate_status():
    """Check if migration signal is still pending."""
    if MIGRATE_SIGNAL.exists():
        return {"running": True, "message": "迁移进行中…"}
    return {"running": False, "message": "无迁移任务"}


# Register BOTH endpoint names the frontend uses
@app.post("/api/run/scan")
async def endpoint_scan():
    return await trigger_scan()


@app.post("/api/run/start")
async def endpoint_start():
    return await start_processing()


@app.post("/api/run/process")
async def endpoint_process():
    """Alias for start — matches the frontend dashboard button."""
    return await start_processing()


@app.post("/api/run/stop")
async def endpoint_stop():
    return await stop_processing()


# ═══════════════════════════════════════════════════════════════════════════
# ── API: status / events / logs ────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/status")
async def api_status():
    return await get_status()


@app.get("/api/events")
async def sse_events():
    async def stream():
        yield f"event: status\ndata: {json.dumps(await get_status(), ensure_ascii=False)}\n\n"
        while True:
            await asyncio.sleep(5)
            try:
                yield f"event: status\ndata: {json.dumps(await get_status(), ensure_ascii=False)}\n\n"
            except Exception:
                pass
    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache"})


@app.get("/api/logs")
async def api_logs(lines: int = Query(default=100, le=500)):
    log_path = OUTPUT_ROOT / "pipeline.log"
    if not log_path.exists():
        return {"logs": []}
    loop = asyncio.get_running_loop()
    def _read():
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            return [l.strip() for l in f.readlines()[-lines:]]
    logs = await loop.run_in_executor(None, _read)
    return {"logs": logs}


# ═══════════════════════════════════════════════════════════════════════════
# ── API: config ────────────────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/config")
async def api_config():
    return get_config()


@app.put("/api/config/vlm")
async def config_vlm(body: dict):
    return _update_config_section("vlm", body)


@app.put("/api/config/asr")
async def config_asr(body: dict):
    return _update_config_section("asr", body)


@app.put("/api/config/prompts")
async def config_prompts(body: dict):
    return _update_config_section("vlm",
        {k: v for k, v in body.items() if k.startswith("prompt_")})


@app.put("/api/config/paths")
async def config_paths(body: dict):
    cfg = get_config()
    if "source_roots" in body:
        cfg["source_roots"] = body["source_roots"]
    if "output_root" in body:
        cfg["output_root"] = body["output_root"]
    _save_json(CONFIG_FILE, cfg)
    return {"ok": True}


@app.post("/api/config/delay")
async def config_delay(body: dict):
    ms = int(body.get("delay_ms", 2000))
    cfg = get_config()
    cfg["delay_between_items_ms"] = ms
    _save_json(CONFIG_FILE, cfg)
    return {"ok": True, "delay_ms": ms}


@app.put("/api/config/scan")
async def config_scan(body: dict):
    cfg = get_config()
    if "auto_scan_enabled" in body:
        cfg["auto_scan_enabled"] = bool(body["auto_scan_enabled"])
    if "auto_scan_interval_minutes" in body:
        cfg["auto_scan_interval_minutes"] = int(body["auto_scan_interval_minutes"])
    _save_json(CONFIG_FILE, cfg)
    return {"ok": True}


def _update_config_section(section: str, values: dict) -> dict:
    cfg = get_config()
    for k, v in values.items():
        cfg[section][k] = v
    _save_json(CONFIG_FILE, cfg)
    return {"ok": True}


# ═══════════════════════════════════════════════════════════════════════════
# ── API: materials browser ─────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/materials/tree")
async def materials_tree():
    cfg = get_config()
    records = await _read_json_thread(str(OUTPUT_ROOT / "index.json")) or []
    by_path: dict[str, dict] = {r.get("path", ""): r for r in records}

    def build_tree(base: str) -> dict:
        p = Path(base)
        if not p.exists():
            return {"name": p.name, "type": "dir", "path": base,
                    "children": [], "file_count": 0, "processed_count": 0}
        children = []
        total_files = 0
        processed_files = 0
        try:
            for sd in sorted([d for d in p.iterdir() if d.is_dir() and not d.name.startswith(".")],
                             key=lambda x: x.name):
                sub = build_tree(str(sd))
                if sub["file_count"] > 0 or sub["children"]:
                    children.append(sub)
                    total_files += sub["file_count"]
                    processed_files += sub["processed_count"]
        except PermissionError:
            pass
        try:
            for f in sorted([f for f in p.iterdir() if f.is_file() and not f.name.startswith(".")],
                            key=lambda x: x.name):
                r = by_path.get(str(f))
                if r:
                    total_files += 1
                    if r.get("stage") in ("asr_done", "content_done", "image"):
                        processed_files += 1
        except PermissionError:
            pass
        return {"name": p.name, "type": "dir", "path": str(p), "children": children,
                "file_count": total_files, "processed_count": processed_files}

    roots = []
    for root in cfg.get("source_roots", []):
        node = build_tree(root)
        if node["file_count"] > 0 or node["children"]:
            roots.append(node)
    return {"source_roots": roots}


@app.get("/api/materials/list")
async def materials_list(path: str = Query(default="")):
    p = Path(path)
    if not p.exists() or not p.is_dir():
        return {"files": [], "path": path}
    records = await _read_json_thread(str(OUTPUT_ROOT / "index.json")) or []
    by_path = {r.get("path", ""): r for r in records}
    files = []
    try:
        for f in sorted([x for x in p.iterdir() if x.is_file() and not x.name.startswith(".")],
                        key=lambda x: x.name):
            r = by_path.get(str(f))
            if r:
                files.append({
                    "file_id": r["file_id"], "filename": r["filename"],
                    "path": r["path"], "type": r["type"],
                    "source_dir": r.get("source_dir", ""),
                    "stage": r.get("stage", "new"),
                    "is_talking_head": r.get("is_talking_head"),
                    "clothing": r.get("clothing"),
                    "error": r.get("error"),
                    "processed": r.get("stage") in ("asr_done", "content_done", "image"),
                })
    except PermissionError:
        pass
    return {"files": files, "path": path}


@app.get("/api/materials/{file_id}")
async def material_detail(file_id: str):
    records = await _read_json_thread(str(OUTPUT_ROOT / "index.json")) or []
    info = next((r for r in records if r["file_id"] == file_id), None)
    if not info:
        return {"error": "not found", "file_id": file_id}

    raw_dir = OUTPUT_ROOT / "raw" / file_id
    detail = {
        "file_id": file_id, "filename": info["filename"],
        "path": info["path"], "type": info["type"],
        "source_dir": info.get("source_dir"),
        "stage": info.get("stage"), "error": info.get("error"),
    }

    meta = _read_json(str(raw_dir / "metadata.json"))
    if meta:
        detail["duration"] = meta.get("duration")
        detail["width"] = meta.get("width")
        detail["height"] = meta.get("height")

    s1 = _read_json(str(raw_dir / "vlm_stage1.json"))
    if s1:
        parsed = (s1.get("normalized", {}) or {}).get("result", {}) or {}
        detail["is_talking_head"] = parsed.get("is_talking_head")
        detail["confidence_stage1"] = parsed.get("confidence")
        detail["stage1_reason"] = parsed.get("reason")
        speaker = parsed.get("speaker", {}) or {}
        if isinstance(speaker, dict):
            detail["clothing"] = {
                "description": speaker.get("clothing", ""),
                "keywords": speaker.get("clothing_keywords", []),
                "distinctive_mark": speaker.get("distinctive_mark"),
            }

    asr = _read_json(str(raw_dir / "asr.json"))
    if asr:
        inner = asr.get("response", asr)
        utts = inner.get("result", inner).get("utterances") or inner.get("result", inner).get("sentences") or []
        detail["asr_transcript"] = "".join(str(s.get("text", "")) for s in utts) or inner.get("result", inner).get("text", "")

    s2 = _read_json(str(raw_dir / "vlm_content.json"))
    if s2:
        parsed = (s2.get("normalized", {}) or {}).get("result", {}) or {}
        detail["material_type"] = parsed.get("material_type")
        detail["products"] = parsed.get("products", [])
        detail["scene"] = parsed.get("scene", {})
        detail["scenario"] = parsed.get("scenario", {})
        detail["keywords"] = parsed.get("keywords", [])
        detail["description_stage2"] = parsed.get("description")

    detail["summary"] = await _read_text_thread(str(OUTPUT_ROOT / "summaries" / f"{file_id}.md"))

    frames_dir = raw_dir / "frames"
    frame_files = []
    if frames_dir.exists():
        frame_files = sorted([f.name for f in frames_dir.iterdir()
                              if f.name.startswith("frame_") and f.name.endswith(".jpg")])
    detail["frames"] = frame_files

    # Thumbnail for images
    thumb_path = raw_dir / "thumbnail.jpg"
    if thumb_path.exists():
        detail["thumbnail"] = f"/api/materials/{file_id}/thumbnail"

    # User fields (from item.json or legacy user/*.json)
    user = _read_user_fields(file_id)
    if user:
        detail["user"] = user

    return detail


def _read_user_fields(file_id: str) -> dict | None:
    """Read user fields from item.json first, fallback to user/*.json."""
    # v2 format: items/{fid}/item.json
    item_path = OUTPUT_ROOT / "items" / file_id / "item.json"
    try:
        if item_path.exists():
            with open(item_path, "r", encoding="utf-8") as f:
                item = json.load(f)
            return item.get("user", {})
    except Exception:
        pass
    # Legacy: user/{fid}.json
    up = OUTPUT_ROOT / "user" / f"{file_id}.json"
    if up.exists():
        try:
            with open(up, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return None


@app.put("/api/materials/{file_id}/user")
async def material_user_update(file_id: str, body: dict):
    """Update user-editable fields: tags, notes, rating, group_id, override_category, favorite."""
    allowed = {"tags", "notes", "rating", "group_id", "override_category", "favorite"}
    updates = {k: v for k, v in body.items() if k in allowed}
    if not updates:
        return {"ok": False, "error": "no valid fields"}
    # Write to user/*.json (simple, works regardless of worker version)
    user_dir = OUTPUT_ROOT / "user"
    os.makedirs(str(user_dir), exist_ok=True)
    up = user_dir / f"{file_id}.json"
    current = {}
    if up.exists():
        try:
            with open(up, "r", encoding="utf-8") as f:
                current = json.load(f)
        except Exception:
            pass
    current.update(updates)
    with open(up, "w", encoding="utf-8") as f:
        json.dump(current, f, ensure_ascii=False, indent=2)
    # Also try updating item.json if it exists
    item_path = OUTPUT_ROOT / "items" / file_id / "item.json"
    if item_path.exists():
        try:
            with open(item_path, "r", encoding="utf-8") as f:
                item = json.load(f)
            item.setdefault("user", {}).update(updates)
            with open(item_path, "w", encoding="utf-8") as f:
                json.dump(item, f, ensure_ascii=False, indent=2)
        except Exception:
            pass
    return {"ok": True, "user": current}


@app.post("/api/materials/{file_id}/retry")
async def material_retry(file_id: str):
    """Reset a failed item back to new so the worker reprocesses it."""
    idx_path = OUTPUT_ROOT / "index.json"
    if not idx_path.exists():
        return {"ok": False, "error": "index.json not found"}
    try:
        with open(idx_path, "r", encoding="utf-8") as f:
            records = json.load(f)
    except Exception:
        return {"ok": False, "error": "cannot read index.json"}
    found = None
    for r in records:
        if r.get("file_id") == file_id:
            found = r; break
    if not found:
        return {"ok": False, "error": "file_id not found"}
    found["stage"] = "new"
    found["error"] = None
    found["retry_count"] = 0
    try:
        with open(idx_path, "w", encoding="utf-8") as f:
            json.dump(records, f, ensure_ascii=False, indent=2)
    except Exception:
        return {"ok": False, "error": "cannot write index.json"}
    return {"ok": True, "message": "已重置，Worker 将重新处理"}


@app.post("/api/materials/retry-all")
async def material_retry_all():
    """Reset ALL abandoned/config_needed items back to new."""
    idx_path = OUTPUT_ROOT / "index.json"
    if not idx_path.exists():
        return {"ok": False, "error": "index.json not found"}
    try:
        with open(idx_path, "r", encoding="utf-8") as f:
            records = json.load(f)
    except Exception:
        return {"ok": False, "error": "cannot read index.json"}
    count = 0
    for r in records:
        if r.get("stage") in ("abandoned", "config_needed"):
            r["stage"] = "new"
            r["error"] = None
            r["retry_count"] = 0
            count += 1
    if count == 0:
        return {"ok": True, "count": 0, "message": "没有需要重试的失败项"}
    try:
        with open(idx_path, "w", encoding="utf-8") as f:
            json.dump(records, f, ensure_ascii=False, indent=2)
    except Exception:
        return {"ok": False, "error": "cannot write index.json"}
    return {"ok": True, "count": count, "message": f"已重置 {count} 条失败项，Worker 将逐条重新处理"}


@app.get("/api/materials/{file_id}/frames/{frame_name}")
async def material_frame(file_id: str, frame_name: str):
    fp = OUTPUT_ROOT / "raw" / file_id / "frames" / frame_name
    if not fp.exists():
        return HTMLResponse("Not found", status_code=404)
    return FileResponse(str(fp), media_type="image/jpeg")


@app.get("/api/materials/{file_id}/thumbnail")
async def material_thumbnail(file_id: str):
    fp = OUTPUT_ROOT / "raw" / file_id / "thumbnail.jpg"
    if not fp.exists():
        return HTMLResponse("Not found", status_code=404)
    return FileResponse(str(fp), media_type="image/jpeg")


@app.get("/api/materials/{file_id}/video")
async def material_video(file_id: str):
    records = await _read_json_thread(str(OUTPUT_ROOT / "index.json")) or []
    info = next((r for r in records if r["file_id"] == file_id), None)
    if not info or info.get("type") != "video":
        return HTMLResponse("Not found", status_code=404)
    video_path = info["path"]
    if not os.path.exists(video_path):
        return HTMLResponse("File not found", status_code=404)
    return FileResponse(video_path, media_type=_guess_video_type(video_path))


# ═══════════════════════════════════════════════════════════════════════════
# ── API: search ────────────────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/search")
async def search_materials(
    q: str = Query(default=""),
    source: str = Query(default=""),
    stage: str = Query(default=""),
    is_talking: str = Query(default=""),
    keyword: str = Query(default=""),
    material_type: str = Query(default=""),
    file_type: str = Query(default=""),
    has_transcript: str = Query(default=""),
    tags: str = Query(default=""),
    favorite: str = Query(default=""),
    group_id: str = Query(default=""),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=5, le=100),
):
    db_path = str(OUTPUT_ROOT / "index.db")
    if not os.path.exists(db_path):
        # Fallback: no SQLite yet, return empty
        return {"total": 0, "results": [], "message": "index.db not found — run migration first"}

    loop = asyncio.get_running_loop()

    def _db_search():
        import sqlite3
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        where = []
        params = []

        # FTS5 full-text search
        use_fts = bool(q and q.strip())
        if use_fts:
            safe = "".join(c for c in q if c.isalnum() or c in " _-*")
            if safe.strip():
                where.append("items_fts MATCH ?")
                params.append(safe)

        # Scalar filters
        if source:
            where.append("items.source_dir = ?"); params.append(source)
        if stage:
            where.append("items.stage = ?"); params.append(stage)
        if is_talking == "yes":
            where.append("items.is_talking_head = 1")
        elif is_talking == "no":
            where.append("items.is_talking_head = 0")
        elif is_talking == "image":
            where.append("items.type = 'image'")
        if file_type:
            where.append("items.type = ?"); params.append(file_type)
        if material_type:
            where.append("items.material_type = ?"); params.append(material_type)
        if has_transcript == "1":
            where.append("items.transcript != ''")
        if favorite == "1":
            where.append("items.favorite = 1")
        if group_id:
            where.append("items.group_id = ?"); params.append(group_id)
        if tags:
            for t in tags.split(","):
                t = t.strip()
                if t:
                    where.append("items.tags LIKE ?"); params.append(f"%{t}%")

        # Keyword: filename + clothing (not FTS, simple LIKE)
        if keyword and not use_fts:
            kw = f"%{keyword}%"
            where.append("(items.filename LIKE ? OR items.clothing_text LIKE ? OR items.clothing_kw LIKE ?)")
            params.extend([kw, kw, kw])

        clause = " AND ".join(where) if where else "1=1"

        if use_fts:
            sql = f"""SELECT items.* FROM items_fts
                       JOIN items ON items_fts.rowid = items.rowid
                       WHERE items_fts MATCH ? AND {clause.replace('items_fts MATCH ? AND ', '')}
                       ORDER BY rank LIMIT ? OFFSET ?"""
            # Rebuild: MATCH param + WHERE params + LIMIT + OFFSET
            match_param = params[0]
            where_params = params[1:]
            params_all = [match_param] + where_params + [page_size, (page - 1) * page_size]
            # Need to reconstruct SQL properly
            if where_params:
                sql = f"""SELECT items.* FROM items_fts
                           JOIN items ON items_fts.rowid = items.rowid
                           WHERE items_fts MATCH ? AND {" AND ".join(where[1:])}
                           ORDER BY rank LIMIT ? OFFSET ?"""
                params_all = [match_param] + where_params + [page_size, (page - 1) * page_size]
            else:
                sql = f"""SELECT items.* FROM items_fts
                           JOIN items ON items_fts.rowid = items.rowid
                           WHERE items_fts MATCH ?
                           ORDER BY rank LIMIT ? OFFSET ?"""
                params_all = [match_param, page_size, (page - 1) * page_size]

            rows = conn.execute(sql, params_all).fetchall()
            total_row = conn.execute(
                f"SELECT COUNT(*) as cnt FROM items_fts JOIN items ON items_fts.rowid = items.rowid WHERE items_fts MATCH ?{' AND '+clause.replace('items_fts MATCH ? AND ','') if where_params else ''}",
                [match_param] + where_params
            ).fetchone()
        else:
            sql = f"SELECT * FROM items WHERE {clause} ORDER BY updated_at DESC LIMIT ? OFFSET ?"
            rows = conn.execute(sql, params + [page_size, (page - 1) * page_size]).fetchall()
            total_row = conn.execute(f"SELECT COUNT(*) as cnt FROM items WHERE {clause}", params).fetchone()

        conn.close()
        return rows, total_row["cnt"] if total_row else 0

    rows, total = await loop.run_in_executor(None, _db_search)
    results = []
    for r in rows:
        d = dict(r)
        clothing = {}
        if d.get("clothing_text"):
            clothing = {"description": d["clothing_text"],
                        "keywords": d["clothing_kw"].split() if d.get("clothing_kw") else []}
        results.append({
            "file_id": d["file_id"], "filename": d["filename"],
            "path": d["path"], "type": d["type"],
            "source_dir": d.get("source_dir", ""),
            "stage": d.get("stage", "new"),
            "is_talking_head": bool(d.get("is_talking_head")),
            "clothing": clothing,
            "error": d.get("error"),
            "processed": d.get("stage") in ("asr_done", "content_done", "done", "image"),
            "tags": d.get("tags", "").split() if d.get("tags") else [],
            "favorite": bool(d.get("favorite")),
        })

    return {"total": total, "page": page, "page_size": page_size, "results": results}


@app.post("/api/search")
async def search_materials_post(body: dict):
    """Structured multi-keyword search with AND/OR logic.
    Matches clothing.keywords, clothing.description, tags, keywords.

    Request:
      {"keywords": ["黄色","连衣裙"], "operator": "and", "page":1, "page_size":20}

    Optional:
      "match_mode": "exact_tag" | "fuzzy"   (default: fuzzy)
      "fields": ["clothing.keywords", "tags"]  (default: all clothing+tags fields)
      "exclude_keywords": ["词1"]              (NOT filter)
      "sort_by": "match_count" | "relevance" | "updated_at"  (default: relevance)
    """
    keywords = body.get("keywords") or []
    operator = body.get("operator", "and").lower()
    page = max(body.get("page", 1), 1)
    page_size = min(max(body.get("page_size", 20), 1), 100)
    match_mode = body.get("match_mode", "fuzzy")
    fields = body.get("fields") or ["clothing.keywords", "clothing.description", "tags", "keywords"]
    exclude_kw = body.get("exclude_keywords") or []
    sort_by = body.get("sort_by", "relevance")

    if not keywords:
        return {"total": 0, "results": [], "error": "keywords required"}

    db_path = str(OUTPUT_ROOT / "index.db")
    if not os.path.exists(db_path):
        return {"total": 0, "results": [], "message": "index.db not found — run migration first"}

    loop = asyncio.get_running_loop()

    def _structured_search():
        import sqlite3
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row

        # Build FTS5 query from keywords
        safe_kws = []
        for kw in keywords:
            safe = "".join(c for c in kw if c.isalnum() or c in " _-")
            if safe.strip():
                safe_kws.append(f'"{safe.strip()}"')

        if not safe_kws:
            return [], 0

        fts_query = f" {operator.upper()} ".join(safe_kws)

        # NOT / exclude keywords
        if exclude_kw:
            not_parts = []
            for ek in exclude_kw:
                safe = "".join(c for c in ek if c.isalnum() or c in " _-")
                if safe.strip():
                    not_parts.append(f'NOT "{safe.strip()}"')
            fts_query += " " + " ".join(not_parts)

        # Determine which columns to search in FTS
        fts_cols = "clothing_text clothing_kw tags keywords"
        if "clothing.description" in fields or "clothing_text" in [f.replace(".","_") for f in fields]:
            pass  # clothing_text already in fts_cols

        # Exact tag mode: only match in clothing_kw and tags (structured keyword fields)
        if match_mode == "exact_tag":
            fts_cols = "clothing_kw tags keywords"

        # Execute FTS5 search
        sql = f"""SELECT items.* FROM items_fts
                   JOIN items ON items_fts.rowid = items.rowid
                   WHERE items_fts MATCH ?
                   ORDER BY rank LIMIT ? OFFSET ?"""
        rows = conn.execute(sql, (fts_query, page_size, (page - 1) * page_size)).fetchall()
        total_row = conn.execute(
            "SELECT COUNT(*) as cnt FROM items_fts JOIN items ON items_fts.rowid = items.rowid WHERE items_fts MATCH ?",
            (fts_query,)
        ).fetchone()
        total = total_row["cnt"] if total_row else 0

        # Build results with matched_keywords
        results = []
        for r in rows:
            d = dict(r)
            clothing_kw_list = d.get("clothing_kw", "").split() if d.get("clothing_kw") else []
            item_tags = d.get("tags", "").split() if d.get("tags") else []
            item_kw_list = d.get("keywords", "").split() if d.get("keywords") else []
            clothing_text = d.get("clothing_text", "") or ""

            search_pool = set(k.lower() for k in clothing_kw_list + item_tags + item_kw_list)
            search_pool.update(clothing_text.lower().split())

            matched = []
            for kw in keywords:
                kw_lower = kw.lower()
                if kw_lower in clothing_text.lower():
                    matched.append(kw)
                elif any(kw_lower in k or k in kw_lower for k in clothing_kw_list + item_tags + item_kw_list):
                    matched.append(kw)

            clothing = {}
            if d.get("clothing_text"):
                clothing = {"description": d["clothing_text"],
                            "keywords": clothing_kw_list}

            results.append({
                "file_id": d["file_id"], "filename": d["filename"],
                "path": d["path"], "type": d["type"],
                "source_dir": d.get("source_dir", ""),
                "stage": d.get("stage", "new"),
                "is_talking_head": bool(d.get("is_talking_head")),
                "clothing": clothing,
                "matched_keywords": matched,
                "match_operator": "and" if operator == "and" else "or",
                "error": d.get("error"),
                "tags": item_tags,
                "favorite": bool(d.get("favorite")),
            })

        # Sort
        if sort_by == "match_count":
            results.sort(key=lambda x: len(x["matched_keywords"]), reverse=True)

        conn.close()
        return results, total

    results, total = await loop.run_in_executor(None, _structured_search)
    return {"total": total, "page": page, "page_size": page_size,
            "operator": operator, "results": results}


# ═══════════════════════════════════════════════════════════════════════════
# ── frontend pages ─────────────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/")
async def materials_home():
    html = await _read_text_thread(str(STATIC_DIR / "materials.html"))
    return HTMLResponse(html or "<h1>materials.html not found</h1>")

@app.get("/search")
async def search_page():
    html = await _read_text_thread(str(STATIC_DIR / "search.html"))
    return HTMLResponse(html or "<h1>search.html not found</h1>")

@app.get("/dashboard")
async def dashboard():
    html = await _read_text_thread(str(STATIC_DIR / "dashboard.html"))
    return HTMLResponse(html or "<h1>dashboard.html not found</h1>")

@app.get("/settings")
async def settings_page():
    html = await _read_text_thread(str(STATIC_DIR / "settings.html"))
    return HTMLResponse(html or "<h1>settings.html not found</h1>")


def main():
    uvicorn.run(app, host="0.0.0.0", port=8788)

if __name__ == "__main__":
    main()