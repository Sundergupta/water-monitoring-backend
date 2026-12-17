from __future__ import annotations

import hashlib
import os
import shutil
from pathlib import Path


class UnsafeStoragePathError(ValueError):
    pass


class LocalRawStorage:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _safe_name(self, filename: str) -> str:
        name = Path(filename).name
        if not name or name in {".", ".."} or name != filename:
            raise UnsafeStoragePathError("Original filename is not a safe storage name")
        if "\x00" in name:
            raise UnsafeStoragePathError("Filename contains a null byte")
        return name

    def archive(self, source: Path, original_filename: str | None = None) -> dict:
        if source.is_symlink():
            raise UnsafeStoragePathError("Source is a symbolic link")
        source = source.resolve()
        if not source.is_file():
            raise FileNotFoundError(str(source))
        name = self._safe_name(original_filename or source.name)
        data = source.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        target = self.root / digest[:2] / digest / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            temporary = target.with_name(target.name + ".tmp")
            with temporary.open("wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, target)
        if hashlib.sha256(target.read_bytes()).hexdigest() != digest:
            raise IOError("Archived raw file checksum mismatch")
        return {
            "archive_path": str(target),
            "file_name": name,
            "file_hash": digest,
            "size_bytes": len(data),
        }

    def replay(self, archive_path: str) -> bytes:
        path = Path(archive_path).resolve()
        try:
            path.relative_to(self.root)
        except ValueError as error:
            raise UnsafeStoragePathError("Archive path escapes raw storage root") from error
        if path.is_symlink():
            raise UnsafeStoragePathError("Archive path is a symbolic link")
        if not path.is_file():
            raise FileNotFoundError(str(path))
        return path.read_bytes()
