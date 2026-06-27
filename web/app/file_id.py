"""File ID — SHA1 of full path, 16-char hex."""
import hashlib

def create_file_id(path: str) -> str:
    return hashlib.sha1(path.encode("utf-8")).hexdigest()[:16]