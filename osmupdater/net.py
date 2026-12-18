"""Crash-safe HTTP downloads."""

from __future__ import annotations

import hashlib
import logging
import os
from pathlib import Path

import httpx

log = logging.getLogger(__name__)


def client(user_agent: str, timeout: float = 60) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": user_agent},
        timeout=httpx.Timeout(timeout, connect=30),
        follow_redirects=True,
    )


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    fsync_dir(path.parent)


def download(http: httpx.Client, url: str, dest: Path, md5: str | None = None) -> Path:
    """Download `url` to `dest` atomically.

    Data goes to `dest.part` and is resumed with an HTTP Range request if a
    previous attempt was interrupted (power loss, network drop). Only a complete
    (and, if given, checksum-verified) file is renamed into place.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    offset = part.stat().st_size if part.exists() else 0
    headers = {"Range": f"bytes={offset}-"} if offset else {}
    with http.stream("GET", url, headers=headers, timeout=httpx.Timeout(300, connect=30)) as resp:
        if resp.status_code == 416:  # already complete
            pass
        else:
            resp.raise_for_status()
            mode = "ab" if offset and resp.status_code == 206 else "wb"
            if mode == "wb" and offset:
                log.info("server ignored range request, restarting %s", url)
            with open(part, mode) as fh:
                for chunk in resp.iter_bytes(1 << 20):
                    fh.write(chunk)
                fh.flush()
                os.fsync(fh.fileno())
    if md5:
        digest = hashlib.md5()
        with open(part, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                digest.update(chunk)
        if digest.hexdigest() != md5:
            part.unlink(missing_ok=True)
            raise ValueError(f"checksum mismatch for {url}")
    os.replace(part, dest)
    fsync_dir(dest.parent)
    return dest
