#!/usr/bin/env python3
"""v1 → v2 migration: build item.json + index.db from existing raw/ + index.json.

Usage: python migrate.py
Safe to run multiple times — skips already-migrated items.
Old files are NOT deleted.
"""
import json, os, sys, time
from pathlib import Path
from app.config import load_config
from app.storage.store import Storage
from app.utils.log import setup, info, warn


def migrate():
    cfg = load_config()
    setup(cfg["output_root"], cfg.get("log_retention_days", 30))
    info("=" * 40)
    info("MIGRATION v1 → v2 STARTED")
    info("=" * 40)

    store = Storage()
    records = store.load_index_sync()
    if not records:
        info("No index.json found — nothing to migrate.")
        return

    total = len(records)
    migrated = 0
    skipped = 0

    for i, r in enumerate(records):
        fid = r["file_id"]
        # Check if already migrated
        if (store.items_dir / fid / "item.json").exists():
            skipped += 1
            continue

        # Read existing raw data
        raw_dir = store.raw_dir / fid
        record = dict(r)  # copy

        # metadata.json
        meta_path = raw_dir / "metadata.json"
        if meta_path.exists():
            try:
                with open(meta_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                record["duration"] = meta.get("duration")
                record["width"] = meta.get("width")
                record["height"] = meta.get("height")
                record["codec"] = meta.get("codec")
            except Exception:
                pass

        # vlm_stage1.json
        s1_path = raw_dir / "vlm_stage1.json"
        if s1_path.exists():
            try:
                with open(s1_path, "r", encoding="utf-8") as f:
                    s1 = json.load(f)
                parsed = (s1.get("normalized", {}) or {}).get("result", {}) or {}
                record["is_talking_head"] = parsed.get("is_talking_head")
                speaker = parsed.get("speaker") or {}
                if isinstance(speaker, dict) and speaker.get("clothing"):
                    record["clothing"] = {
                        "description": speaker.get("clothing", ""),
                        "keywords": speaker.get("clothing_keywords", []),
                        "distinctive_mark": speaker.get("distinctive_mark"),
                    }
            except Exception:
                pass

        # asr.json
        asr_path = raw_dir / "asr.json"
        if asr_path.exists():
            try:
                with open(asr_path, "r", encoding="utf-8") as f:
                    asr_data = json.load(f)
                from app.pipeline.asr_client import extract_transcript
                inner = asr_data.get("response", asr_data)
                record["asr_transcript"] = extract_transcript(inner)
            except Exception:
                pass

        # vlm_content.json
        s2_path = raw_dir / "vlm_content.json"
        if s2_path.exists():
            try:
                with open(s2_path, "r", encoding="utf-8") as f:
                    s2 = json.load(f)
                parsed = (s2.get("normalized", {}) or {}).get("result", {}) or {}
                record["material_type"] = parsed.get("material_type")
                record["products"] = parsed.get("products", [])
                record["scene"] = parsed.get("scene", {})
                record["scenario"] = parsed.get("scenario", {})
                record["keywords"] = parsed.get("keywords", [])
                record["description"] = parsed.get("description", "")
            except Exception:
                pass

        # Determine stage
        if record.get("asr_transcript") and record.get("keywords"):
            record["stage"] = "done"
        elif record.get("asr_transcript") or record.get("keywords"):
            record["stage"] = "partial"
        # else keep original stage

        try:
            store.upsert_db(record)
            migrated += 1
            if migrated % 50 == 0:
                info(f"  Progress: {migrated}/{total}")
        except Exception as exc:
            warn(f"  Failed [{fid}]: {exc}")

    info(f"Migration done: {migrated} migrated, {skipped} skipped, {total} total")
    info("Old files preserved — NOT deleted.")


if __name__ == "__main__":
    migrate()
