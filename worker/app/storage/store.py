"""Storage — thread-safe I/O to output_root (NAS)."""
import asyncio, json, os, threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from ..config import load_config
from ..utils.log import info

_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="io")
_locks: dict[str, threading.Lock] = {}
_locks_lock = threading.Lock()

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

    # ---- Summaries ----
    def save_summary_sync(self, file_id: str, content: str) -> str:
        self.summaries_dir.mkdir(parents=True, exist_ok=True)
        path = self.summaries_dir / f"{file_id}.md"
        with _get_lock(str(path)):
            path.write_text(content, encoding="utf-8")
        return str(path)

    # ---- Index (slim) ----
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

    # ---- TXT files ----
    def _append_txt_sync(self, filename: str, entry: str) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        p = self.root / filename
        with _get_lock(str(p)):
            with open(p, "a", encoding="utf-8") as f:
                f.write(entry + "\n")

    def append_asr_sync(self, entry: str): self._append_txt_sync("asr_transcripts.txt", entry)
    def append_content_sync(self, entry: str): self._append_txt_sync("vlm_content.txt", entry)

    # ---- Dirs ----
    def frames_dir(self, file_id: str) -> str:
        d = self.raw_dir / file_id / "frames"; os.makedirs(d, exist_ok=True); return str(d)
    def audio_dir(self, file_id: str) -> str:
        d = self.raw_dir / file_id; os.makedirs(d, exist_ok=True); return str(d)