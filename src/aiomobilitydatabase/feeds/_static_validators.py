"""The validators kept for a cached static index, in a sidecar beside it.

A static index is revalidated with the validators of the response that
delivered its dataset (see :mod:`.transit`). They are kept beside the
index, in a small JSON file of their own (``STATIC_VALIDATORS_FILENAME``),
never in the index: nothing writes into a shared index after its build.
The record names the dataset it was kept for; a reader counts it only
for an index that holds that dataset.

Everything here touches the filesystem: call it on a worker thread,
under the feed directory's ticket.
"""

from __future__ import annotations

import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from .._json import loads as json_loads
from ._cache_dirs import replace_file

# The sidecar's format: a reader refuses any other.
VALIDATORS_VERSION = 1
# A sidecar is a few hundred bytes: a longer file is not one.
_VALIDATORS_MAX_BYTES = 1 << 16
# Never wait for a writer (a FIFO), never translate line ends (Windows).
_OPEN_FLAGS = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)


@dataclass(frozen=True)
class DatasetValidators:
    """The HTTP validators of the response that delivered a dataset.

    ``etag`` and ``last_modified`` as pinned at receipt (see
    :func:`._freshness.validators_to_keep`); ``url_sha256`` is the sha256
    hex digest of the URL that was asked -- the URL itself can carry a
    key, and the cache is no place for one. ``vary`` names the
    request fields the response's Vary nominated (lower-cased, sorted),
    and ``request_sha256`` digests them as that request carried them (see
    :func:`._freshness.request_sha256`): they may be sent only with a
    request whose fields digest the same.
    """

    etag: str | None
    last_modified: str | None
    url_sha256: str
    vary: tuple[str, ...]
    request_sha256: str


def _read_regular(path: Path, limit: int) -> bytes | None:
    """Return up to ``limit + 1`` bytes of the regular file at ``path``.

    None when it can't be opened or read, or is no regular file. Checked
    on the descriptor itself, opened without waiting: a FIFO put there
    after any check of the path is refused, never waited on for a writer.
    """
    try:
        fd = os.open(path, _OPEN_FLAGS)
    except OSError:
        return None
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return None
        chunks: list[bytes] = []
        size = 0
        while size <= limit:
            chunk = os.read(fd, limit + 1 - size)
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
        return b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(fd)


def load_validators(path: Path) -> tuple[str, DatasetValidators] | None:
    """Return the dataset id and validators the sidecar at ``path`` keeps.

    The sidecar is a JSON object (see :func:`save_validators`). None when
    there is none, or it can't be read (a directory, a FIFO, a device, a
    read refused), or it is no record of this version keeping an ETag or
    a Last-Modified with its URL and request key: never raises. Whether
    its dataset is the one the index beside it holds is the caller's to
    check.
    """
    raw = _read_regular(path, _VALIDATORS_MAX_BYTES)
    if raw is None or len(raw) > _VALIDATORS_MAX_BYTES:
        return None
    try:
        record = json_loads(raw)
    except ValueError:
        return None
    if not isinstance(record, dict):
        return None
    version = record.get("version")
    dataset_id, etag, last_modified, url_sha256, vary, key = (
        record.get(name)
        for name in (
            "dataset_id",
            "etag",
            "last_modified",
            "url_sha256",
            "vary",
            "request_sha256",
        )
    )
    if (
        # bool is an int, and True == 1: only the integer itself.
        type(version) is not int
        or version != VALIDATORS_VERSION
        or not isinstance(dataset_id, str)
        or not _absent_or_text(etag)
        or not _absent_or_text(last_modified)
        or (etag is None and last_modified is None)
        or not isinstance(url_sha256, str)
        or not isinstance(key, str)
        or not isinstance(vary, list)
        or not all(isinstance(name, str) for name in vary)
    ):
        return None
    return dataset_id, DatasetValidators(
        etag, last_modified, url_sha256, tuple(vary), key
    )


def _absent_or_text(value: object) -> bool:
    """Whether a sidecar's validator is absent (null) or a non-empty string."""
    return value is None or (isinstance(value, str) and value != "")


def save_validators(
    path: Path, dataset_id: str, validators: DatasetValidators | None
) -> None:
    """Keep ``validators`` for ``dataset_id`` in the sidecar at ``path``.

    Replaces any sidecar there atomically (a scratch file beside it, then
    a rename): a reader finds the old record or the new one, never a part.
    None removes it: nothing is kept for any dataset. Raises ``OSError``
    when it can't be written or removed.
    """
    if validators is None:
        path.unlink(missing_ok=True)
        return
    record = {
        "version": VALIDATORS_VERSION,
        "dataset_id": dataset_id,
        "etag": validators.etag,
        "last_modified": validators.last_modified,
        "url_sha256": validators.url_sha256,
        "vary": list(validators.vary),
        "request_sha256": validators.request_sha256,
    }
    replace_file(path, json.dumps(record).encode())
