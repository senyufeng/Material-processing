"""Storage — thread-safe I/O to output_root (NAS).

v2: dual-write — old index.json + new SQLite FTS5 index.db coexist.
Old format is NOT removed. Migration is opt-in via migrate.py.
"""
import asyncio, json, os, sqlite3, threading, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from ..config import load_config
from ..utils.log import info

_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="io")
_locks: dict[str, threading.Lock] = {}
_locks_lock = threading.Lock()
_db_local = threading.local()


def _get_lock(path: str) -> threading.Lock:
    with _locks_lock:
        if path not in _locks:
            _locks[path] = threading.Lock()
        return _locks[path]


class Storage:
    def __init__(self):
        cfg = load_config()
        self.root = Path(cfg["output_root"])
        self.raw_dir = self.root / "raw"
        self.summaries_dir = self.root / "summaries"
        self.items_dir = self.root / "items"
        self.db_path = str(self.root / "index.db")

    # ── SQLite ────────────────────────────────────────────────────────────

    def _get_db(self) -> sqlite3.Connection:
        """Per-thread SQLite connection with WAL mode."""
        if not hasattr(_db_local, "conn") or _db_local.conn is None:
            conn = sqlite3.connect(self.db_path)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=3000")
            conn.row_factory = sqlite3.Row
            _db_local.conn = conn
            self._ensure_schema(conn)
        return _db_local.conn

    def _ensure_schema(self, conn: sqlite3.Connection):
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS items (
                rowid INTEGER PRIMARY KEY AUTOINCREMENT,
                file_id TEXT UNIQUE NOT NULL,
                filename TEXT, path TEXT, type TEXT, source_dir TEXT,
                duration REAL, width INTEGER, height INTEGER,
                stage TEXT DEFAULT 'new',
                is_talking_head INTEGER,
                clothing_text TEXT, clothing_kw TEXT,
                transcript TEXT,
                material_type TEXT, products TEXT, scene TEXT,
                keywords TEXT, description TEXT,
                error TEXT,
                -- user fields
                tags TEXT, notes TEXT, rating INTEGER,
                group_id TEXT, override_category TEXT, favorite INTEGER DEFAULT 0,
                created_at TEXT, updated_at TEXT
            );
            CREATE VIRTUAL TABLE IF NOT EXISTS items_fts USING fts5(
                filename, clothing_text, clothing_kw, transcript,
                products, scene, keywords, description,
                tags, notes,
                content='items', content_rowid='rowid'
            );
            CREATE VIRTUAL TABLE IF NOT EXISTS search_trigram USING fts5(
                file_id UNINDEXED, search_text, tokenize='trigram'
            );
            CREATE TRIGGER IF NOT EXISTS items_ai AFTER INSERT ON items BEGIN
                INSERT INTO items_fts(rowid, filename, clothing_text, clothing_kw,
                    transcript, products, scene, keywords, description, tags, notes)
                VALUES (new.rowid, new.filename, new.clothing_text, new.clothing_kw,
                    new.transcript, new.products, new.scene, new.keywords,
                    new.description, new.tags, new.notes);
            END;
            CREATE TRIGGER IF NOT EXISTS items_ad AFTER DELETE ON items BEGIN
                INSERT INTO items_fts(items_fts, rowid, filename, clothing_text,
                    clothing_kw, transcript, products, scene, keywords, description,
                    tags, notes)
                VALUES ('delete', old.rowid, old.filename, old.clothing_text,
                    old.clothing_kw, old.transcript, old.products, old.scene,
                    old.keywords, old.description, old.tags, old.notes);
            END;
            CREATE TRIGGER IF NOT EXISTS items_au AFTER UPDATE ON items BEGIN
                INSERT INTO items_fts(items_fts, rowid, filename, clothing_text,
                    clothing_kw, transcript, products, scene, keywords, description,
                    tags, notes)
                VALUES ('delete', old.rowid, old.filename, old.clothing_text,
                    old.clothing_kw, old.transcript, old.products, old.scene,
                    old.keywords, old.description, old.tags, old.notes);
                INSERT INTO items_fts(rowid, filename, clothing_text, clothing_kw,
                    transcript, products, scene, keywords, description, tags, notes)
                VALUES (new.rowid, new.filename, new.clothing_text, new.clothing_kw,
                    new.transcript, new.products, new.scene, new.keywords,
                    new.description, new.tags, new.notes);
            END;
            CREATE TRIGGER IF NOT EXISTS items_search_trigram_ai
            AFTER INSERT ON items BEGIN
                INSERT INTO search_trigram(file_id, search_text)
                VALUES (new.file_id,
                    COALESCE(new.filename, '') || char(10) ||
                    COALESCE(new.path, '') || char(10) ||
                    COALESCE(new.source_dir, '') || char(10) ||
                    COALESCE(new.clothing_text, '') || char(10) ||
                    COALESCE(new.clothing_kw, '') || char(10) ||
                    COALESCE(new.transcript, '') || char(10) ||
                    COALESCE(new.material_type, '') || char(10) ||
                    COALESCE(new.products, '') || char(10) ||
                    COALESCE(new.scene, '') || char(10) ||
                    COALESCE(new.keywords, '') || char(10) ||
                    COALESCE(new.description, '') || char(10) ||
                    COALESCE(new.tags, '') || char(10) ||
                    COALESCE(new.notes, '')
                );
            END;
            CREATE TRIGGER IF NOT EXISTS items_search_trigram_ad
            AFTER DELETE ON items BEGIN
                DELETE FROM search_trigram WHERE file_id = old.file_id;
            END;
            CREATE TRIGGER IF NOT EXISTS items_search_trigram_au
            AFTER UPDATE ON items BEGIN
                DELETE FROM search_trigram WHERE file_id = old.file_id;
                INSERT INTO search_trigram(file_id, search_text)
                VALUES (new.file_id,
                    COALESCE(new.filename, '') || char(10) ||
                    COALESCE(new.path, '') || char(10) ||
                    COALESCE(new.source_dir, '') || char(10) ||
                    COALESCE(new.clothing_text, '') || char(10) ||
                    COALESCE(new.clothing_kw, '') || char(10) ||
                    COALESCE(new.transcript, '') || char(10) ||
                    COALESCE(new.material_type, '') || char(10) ||
                    COALESCE(new.products, '') || char(10) ||
                    COALESCE(new.scene, '') || char(10) ||
                    COALESCE(new.keywords, '') || char(10) ||
                    COALESCE(new.description, '') || char(10) ||
                    COALESCE(new.tags, '') || char(10) ||
                    COALESCE(new.notes, '')
                );
            END;
        """)
        item_count = conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
        trigram_count = conn.execute("SELECT COUNT(*) FROM search_trigram").fetchone()[0]
        if item_count != trigram_count:
            conn.execute("DELETE FROM search_trigram")
            conn.execute("""
                INSERT INTO search_trigram(file_id, search_text)
                SELECT file_id,
                    COALESCE(filename, '') || char(10) ||
                    COALESCE(path, '') || char(10) ||
                    COALESCE(source_dir, '') || char(10) ||
                    COALESCE(clothing_text, '') || char(10) ||
                    COALESCE(clothing_kw, '') || char(10) ||
                    COALESCE(transcript, '') || char(10) ||
                    COALESCE(material_type, '') || char(10) ||
                    COALESCE(products, '') || char(10) ||
                    COALESCE(scene, '') || char(10) ||
                    COALESCE(keywords, '') || char(10) ||
                    COALESCE(description, '') || char(10) ||
                    COALESCE(tags, '') || char(10) ||
                    COALESCE(notes, '')
                FROM items
            """)
            conn.commit()

    def upsert_db(self, record: dict):
        """Insert or update one record in SQLite. Also writes item.json."""
        conn = self._get_db()
        now = time.strftime("%Y-%m-%dT%H:%M:%S")
        c = record.get("clothing") or {}
        clothing_text = c.get("description", "") if isinstance(c, dict) else ""
        clothing_kw = " ".join(c.get("keywords", [])) if isinstance(c, dict) else ""
        products = json.dumps((record.get("products") or []), ensure_ascii=False)
        scene = json.dumps((record.get("scene") or {}), ensure_ascii=False)
        keywords = " ".join(record.get("keywords") or [])
        tags = " ".join(record.get("tags") or [])
        conn.execute("""
            INSERT INTO items (file_id, filename, path, type, source_dir,
                duration, width, height, stage, is_talking_head,
                clothing_text, clothing_kw, transcript,
                material_type, products, scene, keywords, description,
                error, tags, notes, rating, group_id, override_category, favorite,
                created_at, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(file_id) DO UPDATE SET
                filename=excluded.filename, path=excluded.path,
                type=excluded.type, source_dir=excluded.source_dir,
                duration=excluded.duration, width=excluded.width,
                height=excluded.height, stage=excluded.stage,
                is_talking_head=excluded.is_talking_head,
                clothing_text=excluded.clothing_text,
                clothing_kw=excluded.clothing_kw,
                transcript=excluded.transcript,
                material_type=excluded.material_type,
                products=excluded.products, scene=excluded.scene,
                keywords=excluded.keywords, description=excluded.description,
                error=excluded.error,
                tags=excluded.tags, notes=excluded.notes,
                updated_at=excluded.updated_at
        """, (
            record.get("file_id"), record.get("filename"), record.get("path"),
            record.get("type"), record.get("source_dir"),
            record.get("duration"), record.get("width"), record.get("height"),
            record.get("stage", "new"),
            1 if record.get("is_talking_head") else 0,
            clothing_text, clothing_kw,
            record.get("transcript") or record.get("asr_transcript", ""),
            record.get("material_type"), products, scene, keywords,
            record.get("description") or record.get("description_stage2", ""),
            record.get("error"),
            tags, record.get("notes", ""), record.get("rating"),
            record.get("group_id"), record.get("override_category"),
            1 if record.get("favorite") else 0,
            now, now,
        ))
        conn.commit()
        # Also write item.json
        self._write_item_json(record)

    def update_user_db(self, file_id: str, fields: dict):
        """Update only user-editable fields."""
        conn = self._get_db()
        allowed = {"tags", "notes", "rating", "group_id", "override_category", "favorite"}
        updates = {k: v for k, v in fields.items() if k in allowed}
        if not updates:
            return
        updates["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        sets = ", ".join(f"{k}=?" for k in updates)
        vals = list(updates.values()) + [file_id]
        conn.execute(f"UPDATE items SET {sets} WHERE file_id=?", vals)
        conn.commit()
        # Update item.json user block
        item = self._read_item_json(file_id)
        if item:
            item.setdefault("user", {})
            for k, v in updates.items():
                if k == "updated_at":
                    continue
                item["user"][k] = str(v) if isinstance(v, (list, dict)) else v
            if "tags" in updates and isinstance(updates["tags"], str):
                item["user"]["tags"] = [t.strip() for t in updates["tags"].split() if t.strip()]
            self._write_item_json(item)

    def search_db(self, query: str, filters: dict | None = None,
                  page: int = 1, page_size: int = 20) -> dict:
        """FTS5 full-text search across all indexed fields."""
        conn = self._get_db()
        if not query:
            return {"total": 0, "results": []}
        # Escape FTS5 special chars
        safe = "".join(c for c in query if c.isalnum() or c in " _-")
        if not safe.strip():
            return {"total": 0, "results": []}
        rows = conn.execute(
            "SELECT items.* FROM items_fts JOIN items ON items_fts.rowid = items.rowid "
            "WHERE items_fts MATCH ? ORDER BY rank LIMIT ? OFFSET ?",
            (safe, page_size, (page - 1) * page_size)
        ).fetchall()
        total_row = conn.execute(
            "SELECT COUNT(*) as cnt FROM items_fts WHERE items_fts MATCH ?", (safe,)
        ).fetchone()
        return {
            "total": total_row["cnt"] if total_row else 0,
            "results": [dict(r) for r in rows],
        }

    # ── item.json ─────────────────────────────────────────────────────────

    def _item_path(self, file_id: str) -> Path:
        return self.items_dir / file_id / "item.json"

    def _write_item_json(self, record: dict):
        fid = record.get("file_id")
        if not fid:
            return
        path = self._item_path(fid)
        os.makedirs(path.parent, exist_ok=True)
        c = record.get("clothing") or {}
        item = {
            "file_id": fid,
            "source": {
                "filename": record.get("filename", ""),
                "path": record.get("path", ""),
                "type": record.get("type", "video"),
                "source_dir": record.get("source_dir", ""),
                "size_bytes": record.get("size_bytes", 0),
            },
            "media": {
                "duration": record.get("duration"),
                "width": record.get("width"),
                "height": record.get("height"),
                "codec": record.get("codec"),
            },
            "analysis": {
                "stage1": {
                    "is_talking_head": record.get("is_talking_head"),
                    "clothing": {
                        "description": c.get("description", "") if isinstance(c, dict) else "",
                        "keywords": c.get("keywords", []) if isinstance(c, dict) else [],
                        "distinctive_mark": c.get("distinctive_mark") if isinstance(c, dict) else None,
                    },
                } if record.get("is_talking_head") is not None else None,
                "asr": {
                    "has_speech": bool(record.get("transcript") or record.get("asr_transcript")),
                    "transcript": record.get("transcript") or record.get("asr_transcript", ""),
                } if (record.get("transcript") or record.get("asr_transcript")) else None,
                "stage2": {
                    "material_type": record.get("material_type"),
                    "products": record.get("products", []),
                    "scene": record.get("scene", {}),
                    "scenario": record.get("scenario", {}),
                    "keywords": record.get("keywords", []),
                    "description": record.get("description") or record.get("description_stage2", ""),
                } if record.get("keywords") or record.get("description") or record.get("description_stage2") else None,
            },
            "status": {
                "stage": record.get("stage", "new"),
                "error": record.get("error"),
                "processed_at": time.strftime("%Y-%m-%dT%H:%M:%S") if record.get("stage") not in ("new",) else None,
            },
            "user": {
                "tags": record.get("tags", []),
                "notes": record.get("notes", ""),
                "rating": record.get("rating"),
                "group_id": record.get("group_id"),
                "override_category": record.get("override_category"),
                "favorite": bool(record.get("favorite")),
            },
        }
        lk = _get_lock(str(path))
        with lk:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(item, f, ensure_ascii=False, indent=2)

    def _read_item_json(self, file_id: str) -> dict | None:
        path = self._item_path(file_id)
        if not path.exists():
            return None
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None

    # ── Thread-safe I/O helpers ───────────────────────────────────────────

    def _write_json_sync(self, path: str, data: dict) -> str:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        lk = _get_lock(path)
        with lk:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        return path

    def save_json_sync(self, file_id: str, filename: str, data: dict) -> str:
        d = self.raw_dir / file_id
        os.makedirs(d, exist_ok=True)
        return self._write_json_sync(str(d / filename), data)

    # ── Summaries (keep old format) ───────────────────────────────────────

    def save_summary_sync(self, file_id: str, content: str) -> str:
        self.summaries_dir.mkdir(parents=True, exist_ok=True)
        path = self.summaries_dir / f"{file_id}.md"
        with _get_lock(str(path)):
            path.write_text(content, encoding="utf-8")
        return str(path)

    # ── Index (old format — keep for backward compat) ─────────────────────

    def _read_index_sync(self) -> list[dict]:
        path = self.root / "index.json"
        if path.exists():
            with _get_lock(str(path)):
                with open(path, "r", encoding="utf-8") as f:
                    return json.load(f)
        return []

    def _write_index_sync(self, records: list[dict]) -> str:
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / "index.json"
        slim = []
        for r in records:
            slim.append({
                "file_id": r["file_id"], "filename": r["filename"],
                "path": r["path"], "type": r["type"],
                "source_dir": r["source_dir"], "stage": r["stage"],
                "is_talking_head": r.get("is_talking_head"),
                "clothing": r.get("clothing"),
                "error": r.get("error"),
            })
        with _get_lock(str(path)):
            with open(path, "w", encoding="utf-8") as f:
                json.dump(slim, f, ensure_ascii=False, indent=2)
        info(f"Index saved: {len(slim)} records")
        return str(path)

    async def load_index(self) -> list[dict]:
        return await asyncio.get_running_loop().run_in_executor(_pool, self._read_index_sync)

    def load_index_sync(self) -> list[dict]:
        return self._read_index_sync()

    async def save_index(self, recs: list[dict]) -> str:
        return await asyncio.get_running_loop().run_in_executor(_pool, self._write_index_sync, recs)

    def save_index_sync(self, recs: list[dict]) -> str:
        return self._write_index_sync(recs)

    # ── TXT files (keep old format) ───────────────────────────────────────

    def _append_txt_sync(self, filename: str, entry: str) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        p = self.root / filename
        with _get_lock(str(p)):
            with open(p, "a", encoding="utf-8") as f:
                f.write(entry + "\n")

    def append_asr_sync(self, entry: str):
        self._append_txt_sync("asr_transcripts.txt", entry)

    def append_content_sync(self, entry: str):
        self._append_txt_sync("vlm_content.txt", entry)

    # ── Dirs ──────────────────────────────────────────────────────────────

    def frames_dir(self, file_id: str) -> str:
        d = self.raw_dir / file_id / "frames"
        os.makedirs(d, exist_ok=True)
        return str(d)

    def audio_dir(self, file_id: str) -> str:
        d = self.raw_dir / file_id
        os.makedirs(d, exist_ok=True)
        return str(d)
