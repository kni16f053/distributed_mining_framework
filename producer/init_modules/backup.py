"""Защищенная от сбоев атомарная резервная копия в формате JSON, используемая producer'ом."""
"""Crash-safe atomic JSON backup used by the producer."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from threading import Lock
from typing import Any, Callable, Dict

logger = logging.getLogger(__name__)

__all__ = ["ParserBackup"]


def _flush_and_fsync_file(file_obj) -> None:
    file_obj.flush()
    os.fsync(file_obj.fileno())


def _fsync_directory_posix(dir_path: Path) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(str(dir_path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_directory_win32(dir_path: Path) -> None:
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    resolved = str(dir_path.resolve())

    GENERIC_READ = 0x80000000
    FILE_SHARE_READ = 0x00000001
    FILE_SHARE_WRITE = 0x00000002
    FILE_SHARE_DELETE = 0x00000004
    OPEN_EXISTING = 3
    FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
    FILE_ATTRIBUTE_NORMAL = 0x80

    CreateFileW = kernel32.CreateFileW
    CreateFileW.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    ]
    CreateFileW.restype = wintypes.HANDLE

    def _open_dir(path: str) -> wintypes.HANDLE:
        return CreateFileW(
            path,
            GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_ATTRIBUTE_NORMAL,
            None,
        )

    handle = _open_dir(resolved)
    if int(handle) == -1:
        alt = resolved.rstrip("\\/") + "\\"
        if alt != resolved:
            handle = _open_dir(alt)
    if int(handle) == -1:
        raise OSError(ctypes.get_last_error(), f"CreateFileW (directory) failed: {dir_path}")

    try:
        if not kernel32.FlushFileBuffers(handle):
            logger.debug("FlushFileBuffers for directory skipped: %s", ctypes.get_last_error())
    finally:
        kernel32.CloseHandle(handle)


def _fsync_directory(dir_path: Path) -> None:
    if not dir_path.is_dir():
        return
    if os.name == "nt":
        _fsync_directory_win32(dir_path)
    else:
        _fsync_directory_posix(dir_path)


def _atomic_write_json(backup_path: Path, payload: Dict[str, Any]) -> None:
    temp_path = backup_path.with_suffix(".tmp")
    parent = backup_path.parent
    parent.mkdir(parents=True, exist_ok=True)
    with open(temp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
        _flush_and_fsync_file(f)
    os.replace(temp_path, backup_path)
    _fsync_directory(parent)


class ParserBackup:
    """
    - persist(): collect() -> atomic JSON write
    - reload(): load JSON -> restore(data)
    """

    def __init__(
        self,
        backup_file_path: str,
        collect: Callable[[], Dict[str, Any]],
        restore: Callable[[Dict[str, Any]], None],
    ):
        self.backup_path = Path(backup_file_path)
        self._collect = collect
        self._restore = restore
        self.lock = Lock()

        if self.backup_path.exists():
            self.reload()
        else:
            self._restore({})
            self.persist()

    def reload(self) -> None:
        try:
            with open(self.backup_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                raise ValueError("backup root must be a JSON object")
            self._restore(data)
            logger.info("Loaded backup from %s", self.backup_path)
        except Exception as e:
            logger.error("Backup load failed: %s. Resetting state via restore({}).", e)
            self._restore({})
            self.persist()

    def persist(self) -> None:
        with self.lock:
            payload = self._collect()
            try:
                _atomic_write_json(self.backup_path, payload)
            except Exception:
                temp_path = self.backup_path.with_suffix(".tmp")
                if temp_path.exists():
                    try:
                        temp_path.unlink()
                    except OSError:
                        pass
                raise

