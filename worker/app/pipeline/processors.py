"""Pipeline processors — stage1, asr, stage2, summarizer, image processor."""
import asyncio, base64, io, json, os, traceback
from ..config import load_config
from ..utils.ffmpeg import get_video_metadata, extract_audio, extract_frames
from ..utils.log import info, error, warn
from .vlm_client import classify_frames
from .asr_client import transcribe_audio, extract_transcript
from .embedding_client import embed_text


async def _frame_to_data_url(path: str) -> str:
    with open(path, "rb") as f:
        data = f.read()
    return f"data:image/jpeg;base64,{base64.b64encode(data).decode('ascii')}"


# ── Stage 1: talking-head detection + clothing ──────────────────────────

async def process_stage1(record: dict, store) -> dict:
    cfg = load_config()
    fid = record["file_id"]
    vpath = record["path"]
    info(f"Stage1: {record['filename']}")

    meta = await get_video_metadata(vpath)
    store.save_json_sync(fid, "metadata.json", meta)

    frames_dir = store.frames_dir(fid)
    frames = await extract_frames(vpath, frames_dir, meta["duration"], cfg)
    if not frames:
        record["error"] = "No frames extracted"; return record

    urls = [await _frame_to_data_url(f["path"]) for f in frames]
    result = await classify_frames(urls, cfg["vlm"]["prompt_stage1"])
    store.save_json_sync(fid, "vlm_stage1.json", result)

    if not result.get("ok"):
        record["error"] = f"VLM stage1: {result.get('error','')}"; return record

    parsed = (result.get("normalized", {}) or {}).get("result", {}) or {}
    is_talking = parsed.get("is_talking_head", False)
    record["is_talking_head"] = is_talking

    speaker = parsed.get("speaker") or {}
    if isinstance(speaker, dict) and speaker.get("clothing"):
        record["clothing"] = {"description": speaker.get("clothing", ""),
                              "keywords": speaker.get("clothing_keywords", []),
                              "distinctive_mark": speaker.get("distinctive_mark")}

    if is_talking:
        record["stage"] = "talking_head"
        info(f"  → 口播, clothing: {record['clothing']}")
    else:
        record["stage"] = "stage1_done"
        info(f"  → 非口播 (conf={parsed.get('confidence','?')})")
    return record


# ── ASR ──────────────────────────────────────────────────────────────────

async def process_asr(record: dict, store) -> dict:
    cfg = load_config()
    fid = record["file_id"]
    vpath = record["path"]
    info(f"ASR: {record['filename']}")

    try:
        audio_dir = store.audio_dir(fid)
        audio_path = await extract_audio(vpath, audio_dir)

        raw = await transcribe_audio(audio_path)
        if raw is None:
            warn(f"  → ASR returned empty (no speech or API error)")
            record["asr_transcript"] = ""; return record

        clothing_str = (record.get("clothing") or {}).get("description", "")
        asr_data = {"source_path": vpath, "clothing": clothing_str, "response": raw}
        store.save_json_sync(fid, "asr.json", asr_data)

        transcript = extract_transcript(raw)
        if transcript.strip():
            entry = f"位置：{vpath}##穿搭特征：{clothing_str}##文本内容：{transcript}####"
            store.append_asr_sync(entry)

        record["asr_transcript"] = transcript[:200] if transcript else ""
        record["transcript"] = transcript
        info(f"  → ASR done, transcript: {transcript[:60] if transcript else '(empty)'}...")
    except Exception as exc:
        warn(f"  → ASR skipped (non-critical): {exc}")
        record["asr_transcript"] = ""
    return record


# ── Stage 2: content understanding ───────────────────────────────────────

async def process_stage2(record: dict, store) -> dict:
    cfg = load_config()
    fid = record["file_id"]
    vpath = record["path"]
    info(f"Stage2: {record['filename']}")

    # Ensure metadata exists
    meta_path = os.path.join(str(store.raw_dir / fid), "metadata.json")
    if not os.path.exists(meta_path):
        meta = await get_video_metadata(vpath)
        store.save_json_sync(fid, "metadata.json", meta)

    # Ensure frames exist
    frames_dir = store.frames_dir(fid)
    existing = [f for f in os.listdir(frames_dir)
                if f.startswith("frame_")] if os.path.exists(frames_dir) else []
    if not existing:
        meta = await get_video_metadata(vpath)
        await extract_frames(vpath, frames_dir, meta["duration"], cfg)

    frame_files = sorted([f for f in os.listdir(frames_dir)
                          if f.startswith("frame_")]) if os.path.exists(frames_dir) else []
    urls = [await _frame_to_data_url(os.path.join(frames_dir, fn))
            for fn in frame_files]

    if not urls:
        record["error"] = "No frames for stage2"; return record

    result = await classify_frames(urls, cfg["vlm"]["prompt_stage2"])
    store.save_json_sync(fid, "vlm_content.json", result)

    if not result.get("ok"):
        record["error"] = f"VLM stage2: {result.get('error','')}"; return record

    parsed = (result.get("normalized", {}) or {}).get("result", {}) or {}
    keywords = parsed.get("keywords", [])
    description = parsed.get("description", "")
    record["material_type"] = parsed.get("material_type")
    record["products"] = parsed.get("products", [])
    record["scene"] = parsed.get("scene", {})
    record["scenario"] = parsed.get("scenario", {})
    record["keywords"] = keywords
    record["description"] = description
    kw_str = "·".join(keywords) if keywords else ""
    entry = f"位置：{vpath}##关键词：{kw_str}##原始描述：{description}####"
    store.append_content_sync(entry)

    record["stage"] = "content_done"
    info(f"  → Content done: {parsed.get('material_type','?')} | kw: {kw_str[:60]}")
    return record


# ── Image Processor ──────────────────────────────────────────────────────

async def process_image(record: dict, store) -> dict:
    """图片素材：HEIC→JPEG 转换 + VLM stage2 内容理解。"""
    cfg = load_config()
    fid = record["file_id"]
    ipath = record["path"]
    info(f"Image: {record['filename']}")

    # 1. 加载图片，HEIC 自动转换
    try:
        from PIL import Image
        import pillow_heif
        pillow_heif.register_heif_opener()
    except ImportError as e:
        error(f"pillow / pillow-heif not installed: {e}")
        record["stage"] = "abandoned"
        record["error"] = f"image libs missing: {e}"; return record

    try:
        img = Image.open(ipath)
        info(f"  → loaded: {img.format} {img.size} mode={img.mode}")
        # 统一转 RGB（RGBA→RGB, HEIC→RGB）
        if img.mode in ("RGBA", "P", "LA"):
            img = img.convert("RGB")
        elif img.mode not in ("RGB",):
            img = img.convert("RGB")

        # 保存 metadata（仿 video metadata 结构）
        meta = {"width": img.width, "height": img.height, "format": img.format}
        store.save_json_sync(fid, "metadata.json", meta)

        # 生成缩略图（最大 320px 宽）
        thumb = img.copy()
        thumb.thumbnail((320, 320), Image.LANCZOS)
        thumb_dir = str(store.raw_dir / fid)
        os.makedirs(thumb_dir, exist_ok=True)
        thumb_path = os.path.join(thumb_dir, "thumbnail.jpg")
        thumb.save(thumb_path, "JPEG", quality=85)

        # 转 JPEG buffer → data URL 给 VLM
        buf = io.BytesIO()
        # 原图如果太大，缩放到 1920px 以内再送 VLM
        if max(img.width, img.height) > 1920:
            img.thumbnail((1920, 1920), Image.LANCZOS)
        img.save(buf, "JPEG", quality=92)
        data_url = "data:image/jpeg;base64," + base64.b64encode(buf.getvalue()).decode("ascii")
    except Exception as exc:
        error(f"Image load failed [{record['filename']}]: {exc}")
        record["stage"] = "abandoned"
        record["error"] = f"Image load failed: {exc}"; return record

    # 2. VLM Stage2 内容理解（单图）
    result = await classify_frames([data_url], cfg["vlm"]["prompt_stage2"])
    store.save_json_sync(fid, "vlm_content.json", result)

    if not result.get("ok"):
        record["error"] = f"VLM stage2: {result.get('error','')}"; return record

    parsed = (result.get("normalized", {}) or {}).get("result", {}) or {}
    keywords = parsed.get("keywords", [])
    description = parsed.get("description", "")
    record["material_type"] = parsed.get("material_type")
    record["products"] = parsed.get("products", [])
    record["scene"] = parsed.get("scene", {})
    record["scenario"] = parsed.get("scenario", {})
    record["keywords"] = keywords
    record["description"] = description
    kw_str = "·".join(keywords) if keywords else ""
    entry = f"位置：{ipath}##关键词：{kw_str}##原始描述：{description}####"
    store.append_content_sync(entry)

    record["stage"] = "content_done"
    info(f"  → Image done: {parsed.get('material_type','?')} | kw: {kw_str[:60]}")
    return record


# ── Summarizer ───────────────────────────────────────────────────────────

def generate_summary(record: dict, store) -> str:
    fid = record["file_id"]
    lines = [f"# {record['filename']}", "",
             f"- **来源**：{record['source_dir']}",
             f"- **类型**：{record['type']}"]

    # Metadata
    try:
        mp = os.path.join(str(store.raw_dir / fid), "metadata.json")
        if os.path.exists(mp):
            with open(mp, "r", encoding="utf-8") as f:
                meta = json.load(f)
            lines.append(f"- **时长**：{meta.get('duration',0):.1f}s | "
                         f"**分辨率**：{meta.get('width','?')}×{meta.get('height','?')}")
    except Exception:
        pass

    lines.append(f"- **路径**：{record['path']}"); lines.append("")

    # Stage 1 result
    try:
        s1p = os.path.join(str(store.raw_dir / fid), "vlm_stage1.json")
        if os.path.exists(s1p):
            with open(s1p, "r", encoding="utf-8") as f:
                s1 = json.load(f)
            parsed = (s1.get("normalized", {}) or {}).get("result", {}) or {}
            is_t = parsed.get("is_talking_head", False)
            lines.append("## 分类")
            lines.append(f"- **口播**：{'是' if is_t else '否'} | "
                         f"置信度：{parsed.get('confidence','?')}")
            if parsed.get("reason"):
                lines.append(f"- 依据：{parsed['reason']}")
            lines.append("")
            sp = parsed.get("speaker") or {}
            if isinstance(sp, dict) and sp.get("clothing"):
                lines.append("## 穿搭")
                lines.append(f"- {sp['clothing']}")
                kw = sp.get("clothing_keywords") or []
                if kw: lines.append(f"- 标签：{' · '.join(kw)}")
                if sp.get("distinctive_mark"):
                    lines.append(f"- 特征：{sp['distinctive_mark']}")
                lines.append("")
    except Exception:
        pass

    # ASR transcript
    if record["stage"] == "asr_done":
        try:
            asrp = os.path.join(str(store.raw_dir / fid), "asr.json")
            if os.path.exists(asrp):
                with open(asrp, "r", encoding="utf-8") as f:
                    asr_data = json.load(f)
                transcript = extract_transcript(asr_data.get("response", asr_data))
                if transcript.strip():
                    lines.append("## 转写"); lines.append("")
                    lines.append(transcript); lines.append("")
        except Exception:
            pass

    # Stage 2 content
    if record["stage"] == "content_done":
        try:
            s2p = os.path.join(str(store.raw_dir / fid), "vlm_content.json")
            if os.path.exists(s2p):
                with open(s2p, "r", encoding="utf-8") as f:
                    s2 = json.load(f)
                parsed = (s2.get("normalized", {}) or {}).get("result", {}) or {}
                lines.append("## 内容理解")
                lines.append(f"- 类型：{parsed.get('material_type','?')}")
                if parsed.get("description"):
                    lines.append(f"- 描述：{parsed['description']}")
                kw = parsed.get("keywords") or []
                if kw: lines.append(f"- 关键词：{' · '.join(kw)}")
                lines.append("")
        except Exception:
            pass

    if record["type"] == "image" and record["stage"] == "new":
        lines.append("## 图片素材"); lines.append("- 未进行 VLM 处理"); lines.append("")

    content = "\n".join(lines)
    store.save_summary_sync(fid, content)
    return content


async def generate_embedding(record: dict, store) -> None:
    cfg = load_config()
    emb_cfg = cfg.get("embedding", {})
    if not emb_cfg.get("enabled"):
        return
    fid = record.get("file_id")
    if not fid:
        return
    search_text = store.build_search_text(record)
    if not search_text.strip():
        return
    text_hash = store.search_text_hash(search_text)
    if store.get_embedding_hash(fid) == text_hash:
        return
    try:
        vector = await embed_text(search_text)
        if vector:
            store.upsert_embedding(fid, emb_cfg.get("model", ""), vector, search_text)
            info(f"  -> Embedding indexed: {record.get('filename')} dim={len(vector)}")
    except Exception as exc:
        warn(f"  -> Embedding skipped [{record.get('filename')}]: {exc}")


# ── Daemon loop ──────────────────────────────────────────────────────────

async def run_daemon(stop_event: asyncio.Event):
    """Run the per-file processing loop. Checks stop_event before each file.
    The web container signals stop by placing a file or calling API.
    """
    from ..storage.store import Storage
    store = Storage()
    records = store.load_index_sync()
    if not records:
        info("No index. Run scan first.")
        return

    cfg = load_config()
    delay = cfg["delay_between_items_ms"] / 1000

    videos = [r for r in records if r["type"] == "video" and r["stage"] == "new"]
    info(f"DAEMON START: {len(videos)} new videos to process")

    total = len(videos)
    for i, r in enumerate(videos):
        if stop_event.is_set():
            info(f"Stop signal received at {i}/{total}. Exiting.")
            break

        info(f"\n[{i+1}/{total}] {r['filename']} ({r['source_dir']})")
        try:
            await process_stage1(r, store)
            await asyncio.sleep(0.5)

            if r.get("is_talking_head"):
                await process_asr(r, store)
            else:
                await process_stage2(r, store)

            generate_summary(r, store)
            store.save_index_sync(records)
        except Exception as exc:
            error(f"FAILED [{r['filename']}]: {exc}")
            traceback.print_exc()
            r["error"] = str(exc)
            r["retry_count"] = r.get("retry_count", 0) + 1
            if r["retry_count"] >= cfg["retry_max"]:
                r["stage"] = "abandoned"
                warn(f"Giving up on {r['filename']} after {cfg['retry_max']} retries")

        if stop_event.is_set():
            break
        if delay and i < total - 1:
            await asyncio.sleep(delay)

    # Images — just record
    images = [r for r in records if r["type"] == "image"]
    for r in images:
        r["stage"] = "image"
        generate_summary(r, store)

    store.save_index_sync(records)
    _generate_readme(store, records)
    info("DAEMON COMPLETE")


def _generate_readme(store, records) -> None:
    videos = [r for r in records if r["type"] == "video"]
    talking = [r for r in videos if r.get("is_talking_head")]
    lines = [
        "# 素材库 AI 数据说明", "",
        f"共 {len(records)} 条素材（{len(videos)} 视频 + "
        f"{len(records)-len(videos)} 图片）",
        f"其中口播视频 {len(talking)} 条", "",
        "## 检索方式", "",
        "### 按分类查 index.json",
        "```bash",
        "cat index.json | python -c \"import json,sys; d=json.load(sys.stdin); "
        "[print(r['filename']) for r in d if r.get('is_talking_head')]\"",
        "```", "",
        "### 全文搜索",
        "```bash",
        "grep -r '连衣裙' summaries/",
        "grep -r '智能门锁' summaries/",
        "grep -r '玄关' summaries/",
        "```", "",
        "### 查 ASR 文案",
        "```bash", "cat asr_transcripts.txt", "```", "",
        "## 数据格式", "",
        "### summaries/{file_id}.md",
        "每个素材一个 markdown，包含分类、穿搭、产品、场景、转写等完整信息。", "",
        "### asr_transcripts.txt",
        "格式：`位置：..##穿搭特征：..##文本内容：..####`",
        "每条记录一行，`##` 分隔字段，`####` 结尾。", "",
        "### vlm_content.txt",
        "格式：`位置：..##关键词：..##原始描述：..####`", "",
        "## 目录结构",
        "```", "raw/          ← API 原始回传数据（JSON + 帧 + 音频）",
        "summaries/    ← AI 可读摘要（markdown）",
        "index.json    ← 全局检索索引", "```",
    ]
    store.summaries_dir.mkdir(parents=True, exist_ok=True)
    (store.root / "README.md").write_text("\n".join(lines), encoding="utf-8")
    info("README written")
