"""
Хранилище результатов только для добавления строк JSON.

Каждая сброшенная строка: {"key": "<item_key>", "value": <response_json>}

Записи атомарно вставляются в конец. Сбой в середине записи может привести к появлению усеченной завершающей
строки, которая автоматически пропускается при восстановлении (стандартный контракт на сбой в JSONL).
"""
"""
Append-only JSON Lines result store.

Each flushed line: {"key": "<item_key>", "value": <response_json>}

Writes are append + fsync. A crash mid-write may leave a truncated trailing
line, which is silently skipped on recovery (standard JSONL crash contract).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, List, Set, Tuple


def _read_last_n_jsonl_keys(path: Path, n: int) -> Set[str]:
    """
    Read last *n* valid JSONL lines from *path* by seeking from the end.
    Returns the set of "key" field values found. No full-file load.
    """
    if not path.exists() or n <= 0:
        return set()

    chunk_size = 8192
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        if size == 0:
            return set()

        lines: list = []
        remainder = b""
        pos = size

        while pos > 0 and len(lines) < n + 1:
            read_len = min(chunk_size, pos)
            pos -= read_len
            f.seek(pos)
            data = f.read(read_len) + remainder
            parts = data.split(b"\n")
            remainder = parts[0]
            lines = parts[1:] + lines

        if remainder:
            lines = remainder.split(b"\n") + lines

    keys: Set[str] = set()
    valid = [ln.strip() for ln in lines if ln.strip()]
    for raw in valid[-n:]:
        try:
            entry = json.loads(raw)
            k = entry.get("key")
            if isinstance(k, str) and k:
                keys.add(k)
        except (json.JSONDecodeError, AttributeError, ValueError):
            pass  # skip malformed / truncated last line
    return keys


class JsonLinesResultStore:
    """
    Append-only JSONL result store (single-writer, no locking needed).

    Public API
    ----------
    append_lines(entries)   — write N lines + fsync
    read_last_n_keys(n)     — return set of keys from last n valid lines
    clear()                 — delete file (fresh start / checksum mismatch)
    """

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append_lines(self, entries: List[Tuple[str, Any]]) -> None:
        """Append *entries* as JSONL lines and fsync. Non-atomic at file level;
        a crash mid-write leaves a truncated last line (skipped on load)."""
        if not entries:
            return
        with open(self.path, "a", encoding="utf-8", newline="\n") as f:
            for key, value in entries:
                line = json.dumps({"key": key, "value": value}, ensure_ascii=False)
                f.write(line + "\n")
            f.flush()
            os.fsync(f.fileno())

    def read_last_n_keys(self, n: int) -> Set[str]:
        """Return keys from the last *n* valid JSONL lines (no full-file load)."""
        return _read_last_n_jsonl_keys(self.path, n)

    def clear(self) -> None:
        """Delete the results file (called on fresh start or checksum mismatch)."""
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass
