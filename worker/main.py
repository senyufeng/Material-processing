#!/usr/bin/env python3
"""Material Pipeline Worker — CLI commands and daemon mode.

Usage:
    python main.py scan              # Scan source roots → index.json
    python main.py process           # One-shot: process all new videos then exit
    python main.py daemon            # Daemon: scan loop + process loop, watches stop signal
    python main.py status            # Show pipeline stage counts
"""
import asyncio, json, os, sys, time, traceback
from pathlib import Path

from app.config import load_config
from app.pipeline.scanner import scan_all
from app.storage.store import Storage
from app.utils.ffmpeg import SubprocessError
from app.pipeline.processors import (
    process_stage1, process_asr, process_stage2,
    process_image, generate_summary, generate_embedding,
)
from app.utils.log import setup, info, warn, error

STOP_FILE = "/shared/stop.signal"
STATUS_FILE = "/shared/status.json"
MIGRATE_FILE = "/shared/migrate.signal"
EMBED_FILE = "/shared/embed.signal"
EMBED_STATUS_FILE = "/shared/embedding_status.json"


# ── Helpers ──────────────────────────────────────────────────────────────

def stop_requested() -> bool:
    return Path(STOP_FILE).exists()


def needs_processing(r: dict) -> bool:
    """Video needs processing if stage is new, stage1_done, or talking_head."""
    return r.get("stage") in ("new", "stage1_done", "talking_head")


def clear_stop():
    try:
        Path(STOP_FILE).unlink(missing_ok=True)
    except Exception:
        pass


def write_status(data: dict):
    try:
        p = Path(STATUS_FILE)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
    except Exception:
        pass


def write_embed_status(data: dict):
    try:
        p = Path(EMBED_STATUS_FILE)
        p.parent.mkdir(parents=True, exist_ok=True)
        payload = {"ts": time.time(), **data}
        with open(p, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)
    except Exception:
        pass


# ── Commands ──────────────────────────────────────────────────────────────

async def cmd_scan():
    info("=" * 40); info("SCAN STARTED"); info("=" * 40)
    store = Storage()
    records = scan_all()
    await store.save_index(records)
    info(f"Scan done: {len(records)} indexed")


async def cmd_process():
    """One-shot: process all new videos, then exit."""
    store = Storage()
    records = store.load_index_sync()
    if not records:
        info("No index. Run scan first."); return
    cfg = load_config()
    delay = cfg["delay_between_items_ms"] / 1000

    videos = [r for r in records if r["type"] == "video" and needs_processing(r)]
    images = [r for r in records if r["type"] == "image" and r["stage"] == "new"]
    info(f"PROCESS: {len(videos)} new videos + {len(images)} new images")

    for i, r in enumerate(videos):
        if stop_requested():
            info("Stop signal received."); break
        info(f"\n[{i+1}/{len(videos)}] {r['filename']} ({r['source_dir']})")
        await _process_one(r, store, cfg)
        store.save_index_sync(records)
        if delay and i < len(videos) - 1 and not stop_requested():
            await asyncio.sleep(delay)

    for i, r in enumerate(images):
        if stop_requested():
            info("Stop signal received."); break
        info(f"\n[IMG {i+1}/{len(images)}] {r['filename']} ({r['source_dir']})")
        try:
            await process_image(r, store)
            generate_summary(r, store)
            store.upsert_db(r)
            await generate_embedding(r, store)
        except Exception as exc:
            error(f"Image failed [{r['filename']}]: {exc}")
            r["error"] = str(exc)
        store.save_index_sync(records)
        if delay and i < len(images) - 1 and not stop_requested():
            await asyncio.sleep(delay)

    store.save_index_sync(records)
    info("PROCESS DONE")
    await cmd_status()


async def cmd_daemon():
    """Daemon mode — periodic scan + per-file processing loop.

    - On startup, scans all source roots
    - Then enters the main loop: process one file → check if re-scan due →
      process next file → ... until stopped
    - Re-scan interval is controlled by auto_scan_interval_minutes in config
    - Stop signal: presence of STOP_FILE (written by web container on /api/run/stop)
    """
    clear_stop()
    info("=" * 40)
    info("DAEMON STARTED")
    info("=" * 40)

    store = Storage()
    cfg = load_config()
    last_scan = 0.0

    # Initial scan
    await cmd_scan()
    last_scan = time.time()

    while True:
        # ── Run migration if requested ──
        if Path(MIGRATE_FILE).exists():
            info("📦 Migration signal detected — running migrate.py...")
            try:
                from migrate import migrate as run_migrate
                run_migrate()
                Path(MIGRATE_FILE).unlink(missing_ok=True)
                info("✅ Migration complete")
            except Exception as exc:
                error(f"Migration failed: {exc}")
                Path(MIGRATE_FILE).unlink(missing_ok=True)

        if Path(EMBED_FILE).exists():
            info("Embedding signal detected - running embedding backfill...")
            try:
                await cmd_embed()
                info("Embedding backfill complete")
            except Exception as exc:
                error(f"Embedding backfill failed: {exc}")
            finally:
                Path(EMBED_FILE).unlink(missing_ok=True)

        # ── Pause while stopped ──
        if stop_requested():
            info("⏸  Stop signal active, pausing...")
            write_status({"running": False, "stage": "paused", "file": None,
                          "ts": time.time()})
            while stop_requested():
                await asyncio.sleep(3)  # check every 3s
                # re-read config in case settings changed
                cfg = load_config()
            info("▶  Stop signal cleared, resuming...")
            write_status({"running": True, "stage": "resuming", "file": None,
                          "ts": time.time()})
            # Re-scan after resume to pick up any changes
            records = scan_all()
            await store.save_index(records)
            last_scan = time.time()

        # ── Re-scan if interval elapsed ──
        if cfg.get("auto_scan_enabled", True):
            interval_sec = cfg.get("auto_scan_interval_minutes", 30) * 60
            if time.time() - last_scan >= interval_sec:
                info("⏰ Auto-scan triggered")
                records = scan_all()
                await store.save_index(records)
                last_scan = time.time()

        # ── Pick next new video or image ──
        records = store.load_index_sync()
        if not records:
            await asyncio.sleep(10)
            continue

        videos = [r for r in records if r["type"] == "video" and needs_processing(r)]
        images = [r for r in records if r["type"] == "image" and r["stage"] == "new"]
        if not videos and not images:
            for _ in range(20):
                if stop_requested():
                    break
                await asyncio.sleep(3)
            continue

        if videos:
            r = videos[0]
            info(f"\n[{r['filename']}] ({r['source_dir']})")
            await _process_one(r, store, cfg)
        else:
            r = images[0]
            info(f"\n[IMG {r['filename']}] ({r['source_dir']})")
            try:
                await process_image(r, store)
                generate_summary(r, store)
                store.upsert_db(r)
                await generate_embedding(r, store)
            except Exception as exc:
                error(f"Image failed [{r['filename']}]: {exc}")
                r["error"] = str(exc)
        store.save_index_sync(records)

        # ── Inter-item delay ──
        delay = cfg["delay_between_items_ms"] / 1000
        if delay > 0 and not stop_requested():
            await asyncio.sleep(delay)

        # Re-read config in case delay/interval was changed via UI
        cfg = load_config()

    info("DAEMON EXITED")
    write_status({"running": False, "stage": "stopped"})


async def _process_one(r: dict, store: Storage, cfg: dict):
    """Single file full pipeline: stage1 + asr + stage2 → summary.
    v2: all 3 stages always run regardless of is_talking_head.
    Source presets in config can skip specific stages per directory."""
    retry_max = cfg.get("retry_max", 3)
    presets = cfg.get("source_presets", {}).get(r.get("source_dir", ""), {})
    try:
        # Skip stage1 if already done (items with stage1_done / talking_head)
        stage1_done = r.get("is_talking_head") is not None
        if not presets.get("skip_stage1") and not stage1_done:
            await process_stage1(r, store)
            await asyncio.sleep(0.5)

        if not presets.get("skip_asr"):
            await process_asr(r, store)
        if not presets.get("skip_stage2"):
            await process_stage2(r, store)

        r["stage"] = "done"
        generate_summary(r, store)
        store.upsert_db(r)
        await generate_embedding(r, store)
    except RuntimeError as exc:
        msg = str(exc)
        if "api_key not configured" in msg or "config" in msg.lower():
            error(f"SKIP [{r['filename']}]: {msg}")
            r["stage"] = "config_needed"
            r["error"] = msg
        else:
            r["retry_count"] = r.get("retry_count", 0) + 1
            r["error"] = msg
            if r["retry_count"] >= retry_max:
                r["stage"] = "abandoned"
                warn(f"Abandoned [{r['filename']}] after {retry_max} retries")
            else:
                error(f"RETRY [{r['filename']}] ({r['retry_count']}/{retry_max}): {msg}")
    except Exception as exc:
        msg = str(exc)
        r["error"] = msg
        # ffmpeg/file errors are not transient — skip immediately
        if isinstance(exc, SubprocessError) and "ffmpeg" in msg:
            r["stage"] = "abandoned"
            error(f"FFMPEG FAIL [{r['filename']}]: {msg}")
        else:
            r["retry_count"] = r.get("retry_count", 0) + 1
            if r["retry_count"] >= retry_max:
                r["stage"] = "abandoned"
                warn(f"Abandoned [{r['filename']}] after {retry_max} retries")
            else:
                error(f"RETRY [{r['filename']}] ({r['retry_count']}/{retry_max}): {msg}")


async def cmd_status():
    store = Storage()
    records = store.load_index_sync()
    if not records:
        print("No index. Run scan first."); return
    from collections import Counter
    c = Counter(r.get("stage", "unknown") for r in records)
    print(f"\nTotal: {len(records)}")
    print(f"  new:         {c.get('new',0)}")
    print(f"  asr_done:    {c.get('asr_done',0)} (口播→ASR完成)")
    print(f"  content_done:{c.get('content_done',0)} (非口播→内容完成)")
    print(f"  abandoned:   {c.get('abandoned',0)} (已放弃)")
    print()


async def cmd_embed():
    """Backfill embeddings for all indexed items."""
    store = Storage()
    records = store.load_index_sync()
    if not records:
        write_embed_status({"running": False, "done": 0, "total": 0, "message": "No index. Run scan first."})
        info("No index. Run scan first."); return
    total = len(records)
    done = 0
    write_embed_status({"running": True, "done": 0, "total": total, "message": "Embedding backfill started"})
    for i, r in enumerate(records, start=1):
        if stop_requested():
            info("Stop signal received."); break
        if not store.item_exists(r.get("file_id", "")):
            store.upsert_db(r)
        await generate_embedding(r, store)
        done += 1
        if done == total or done % 10 == 0:
            write_embed_status({
                "running": True, "done": done, "total": total,
                "current_file": r.get("filename", ""),
                "message": f"Embedding progress: {done}/{total}",
            })
        if done % 50 == 0:
            info(f"Embedding progress: {done}/{total}")
    write_embed_status({"running": False, "done": done, "total": total, "message": f"Embedding backfill done: {done}/{total}"})
    info(f"Embedding backfill done: {done}/{total}")


COMMANDS = {
    "scan":    cmd_scan,
    "process": cmd_process,
    "daemon":  cmd_daemon,
    "status":  cmd_status,
    "embed":   cmd_embed,
}


def main():
    cfg = load_config()
    setup(cfg["output_root"], cfg.get("log_retention_days", 30))
    info("Material Pipeline Worker starting...")

    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    fn = COMMANDS.get(cmd)
    if not fn:
        print(f"Usage: python main.py <{'|'.join(COMMANDS)}>")
        sys.exit(1)
    asyncio.run(fn())


if __name__ == "__main__":
    main()
