"""File scanner — discover all video/image files in source roots.

Incremental: loads existing index.json and preserves prior stage so
re-scanning does NOT reset progress for already-processed files.
New files default to stage="new".
"""
import json, os
from collections import Counter
from pathlib import Path
from ..config import load_config
from ..utils.file_id import create_file_id
from ..utils.log import info


def scan_all() -> list[dict]:
    cfg = load_config()
    video_exts = set(cfg["video_extensions"])
    image_exts = set(cfg["image_extensions"])
    all_files: list[dict] = []
    seen: set[str] = set()

    prev_by_id = _load_prev(cfg["output_root"])

    for root in cfg["source_roots"]:
        rp = Path(root)
        if not rp.exists():
            info(f"Source root missing, skip: {root}")
            continue
        count = 0
        for dirpath, _, fnames in os.walk(rp):
            for fn in fnames:
                if fn.startswith("._") or fn.startswith("."):
                    continue
                full = os.path.join(dirpath, fn)
                if full in seen:
                    continue
                seen.add(full)
                ext = Path(fn).suffix
                if ext.lower() in video_exts:
                    ftype = "video"
                elif ext.lower() in image_exts:
                    ftype = "image"
                else:
                    continue
                rec = _make_record(full, ftype, root)
                prev = prev_by_id.get(rec["file_id"])
                if prev and prev.get("stage") not in (None, "new"):
                    rec["stage"] = prev["stage"]
                    rec["is_talking_head"] = prev.get("is_talking_head")
                    rec["clothing"] = prev.get("clothing")
                else:
                    recovered = _recover(rec["file_id"], cfg["output_root"])
                    if recovered:
                        rec["stage"] = recovered["stage"]
                        rec["is_talking_head"] = recovered.get("is_talking_head")
                all_files.append(rec)
                count += 1
        info(f"Scanned {root}: {count} files")

    c = Counter(r["stage"] for r in all_files)
    info(f"Total: {len(all_files)} ({c.get('new',0)} new, "
         f"{c.get('asr_done',0)+c.get('content_done',0)} done)")
    return all_files


def _load_prev(output_root: str) -> dict[str, dict]:
    p = Path(output_root) / "index.json"
    if not p.exists():
        return {}
    try:
        with open(p, "r", encoding="utf-8") as f:
            return {r["file_id"]: r for r in json.load(f) if "file_id" in r}
    except Exception:
        return {}


def _recover(file_id: str, output_root: str) -> dict | None:
    raw = Path(output_root) / "raw" / file_id
    if not raw.exists():
        return None
    if (raw / "asr.json").exists():
        return {"stage": "asr_done", "is_talking_head": True}
    if (raw / "vlm_content.json").exists():
        return {"stage": "content_done", "is_talking_head": False}
    if (raw / "vlm_stage1.json").exists():
        talking = _parse_talking(raw / "vlm_stage1.json")
        if talking is None:
            return {"stage": "stage1_done"}
        return {"stage": "talking_head" if talking else "stage1_done",
                "is_talking_head": talking}
    return None


def _parse_talking(path: Path) -> bool | None:
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
        parsed = (d.get("normalized", {}) or {}).get("result", {}) or {}
        return bool(parsed.get("is_talking_head"))
    except Exception:
        return None


def _make_record(full: str, ftype: str, source_root: str) -> dict:
    p = Path(full)
    st = p.stat()
    return {
        "file_id": create_file_id(str(p)),
        "filename": p.name,
        "path": str(p),
        "type": ftype,
        "source_dir": Path(source_root).name,
        "size_bytes": st.st_size,
        "stage": "new",
        "is_talking_head": None,
        "clothing": None,
        "error": None,
        "retry_count": 0,
    }