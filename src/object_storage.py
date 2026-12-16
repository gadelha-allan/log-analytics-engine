"""Publish pipeline outputs to S3, MinIO, and other fsspec filesystems."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from fsspec.core import url_to_fs

from .publication import PublicationRecoveryError

logger = logging.getLogger(__name__)


def is_remote(path: str | Path) -> bool:
    return "://" in str(path)


def resolve(url: str | Path) -> tuple[Any, str]:
    """Return the filesystem and its path, always bypassing cached listings."""
    fs, root = url_to_fs(str(url))
    fs.invalidate_cache()
    return fs, root.rstrip("/")


def has_files(url: str | Path) -> bool:
    fs, root = resolve(url)
    return bool(fs.find(root))


def validate_destinations(lake: str | Path, quarantine: str | Path) -> None:
    if not (is_remote(lake) and is_remote(quarantine)):
        raise ValueError(
            "Lake e quarentena precisam estar ambos em object storage ou ambos "
            f"no disco local: {lake}, {quarantine}"
        )
    roots = []
    for url in (lake, quarantine):
        fs, root = resolve(url)
        # Publishing at the bucket root would delete unrelated objects.
        if "/" not in root:
            raise ValueError(f"Informe um prefixo dentro do bucket: {url}")
        roots.append((fs, f"{root}/"))
    (lake_fs, lake_root), (quarantine_fs, quarantine_root) = roots
    if lake_fs == quarantine_fs and (
        lake_root.startswith(quarantine_root) or quarantine_root.startswith(lake_root)
    ):
        raise ValueError(
            "Lake e quarentena precisam de prefixos separados, "
            f"sem sobreposicao: {lake}, {quarantine}"
        )


@dataclass
class _Replacement:
    fs: Any
    uploads: dict[str, str]  # remote key -> local file
    backups: dict[str, str]  # published key -> backup key
    backup_root: str

    def back_up(self) -> None:
        if self.backups:
            self.fs.copy(list(self.backups), list(self.backups.values()))

    def install(self) -> None:
        if self.uploads:
            self.fs.put(list(self.uploads.values()), list(self.uploads))
        stale = sorted(set(self.backups) - set(self.uploads))
        if stale:
            self.fs.rm(stale)

    def restore(self) -> None:
        if self.backups:
            self.fs.copy(list(self.backups.values()), list(self.backups))
        self.fs.invalidate_cache()
        added = [
            key
            for key in self.uploads
            if key not in self.backups and self.fs.exists(key)
        ]
        if added:
            self.fs.rm(added)

    def discard_backup(self) -> None:
        try:
            self.fs.invalidate_cache()
            if self.fs.find(self.backup_root):
                self.fs.rm(self.backup_root, recursive=True)
        except Exception as exc:
            logger.warning(
                "Nao foi possivel remover o backup %s: %s", self.backup_root, exc
            )


def _plan(prepared: Path, url: str | Path) -> _Replacement:
    fs, root = resolve(url)
    parent, name = root.rsplit("/", 1)
    backup_root = f"{parent}/.{name}.backup-{uuid4().hex}"
    return _Replacement(
        fs=fs,
        uploads={
            f"{root}/{path.relative_to(prepared).as_posix()}": str(path)
            for path in sorted(prepared.rglob("*"))
            if path.is_file()
        },
        backups={key: backup_root + key[len(root) :] for key in fs.find(root)},
        backup_root=backup_root,
    )


def publish_remote(outputs: tuple[tuple[Path, str | Path], ...]) -> None:
    """Replace remote prefixes for one writer, with rollback on failure.

    Object stores have no atomic directory rename, so published objects are
    copied to a sibling prefix before anything is overwritten or deleted.
    """
    replacements = [_plan(prepared, url) for prepared, url in outputs]
    destinations = ", ".join(str(url) for _, url in outputs)
    installed: list[_Replacement] = []
    try:
        for replacement in replacements:
            replacement.back_up()
        for replacement in replacements:
            installed.append(replacement)
            replacement.install()
    except BaseException as exc:
        logger.error("Falha na publicacao: %s. Iniciando recuperacao.", exc)
        errors: list[str] = []
        for replacement in reversed(installed):
            try:
                replacement.restore()
            except Exception as recovery_exc:
                errors.append(f"{replacement.backup_root}: {recovery_exc}")
        if errors:
            raise PublicationRecoveryError(
                "Recuperacao incompleta. Backups preservados. " + "; ".join(errors)
            ) from exc
        for replacement in replacements:
            replacement.discard_backup()
        logger.info("Recuperacao concluida; saida anterior restaurada.")
        raise

    logger.info("Publicacao concluida para %s", destinations)
    for replacement in replacements:
        replacement.discard_backup()
