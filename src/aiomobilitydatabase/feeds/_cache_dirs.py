"""Directories under a client's ``cache_dir``: feed names and purges.

Which names a feed may take, and who may write while a purge runs. A
feed's static index lives in ``<cache_dir>/<key>``, the key a catalog
feed id (catalog or export data) or a direct handle's ``url-<hash>``. One
name is the library's own: :data:`EXPORT_DIR`, where the public catalog
export is kept. :func:`feed_dir_problem` is the one check every feed key
passes, before a build writes and before a purge deletes, so no feed can
reach the export's directory, the cache root, or anything outside it.

The registry is process-wide, keyed by resolved path folded as
:func:`_folded` folds a name (see :func:`_key`): a consumer may build from
one client and purge from another, under another spelling of the path.
Every write under a cache root runs through :func:`run` holding a
:class:`Ticket` for the root and the directory it writes in.
:func:`purge` invalidates the tickets of what it deletes, waits until no
write runs there (a build checks
:meth:`Ticket.stale` between batches and stops early), then deletes. A
write whose ticket a purge invalidated raises
:class:`DirectoryPurgedError` instead of starting, or, when the purge
came while it ran, hands its result to ``discard`` and raises.

The registry covers writes, not reads: a purge doesn't wait for a handle's
open index connection. On POSIX the file is unlinked under it and the
handle keeps reading what it opened; on Windows deleting an open file
fails, and the purge raises that ``PermissionError``. It keeps a few
integers for each directory a ticket was ever taken for, for the life of
the process, since a generation must never restart under a held ticket;
that is one entry per feed ever cached, not per request. A purge of a
directory no ticket names drops its entry when it ends.

Everything here touches the filesystem or blocks: call it on a worker
thread, never on the event loop.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import threading
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

EXPORT_DIR = ".public-catalog"

_NOT_A_CHILD = "escapes the cache directory: it does not name a direct child"
_RESERVED = "is reserved: the public catalog export is kept there"

# On Windows a colon in a name selects an alternate data stream:
# ``name::$INDEX_ALLOCATION`` is the directory ``name`` itself.
_WINDOWS = os.name == "nt"


def _folded(name: str) -> str:
    """Return ``name`` as a case- and normalization-insensitive filesystem sees it.

    APFS is case- and normalization-insensitive, NTFS case-insensitive:
    NFKC then casefold covers both, and NFKC is wider than the canonical
    forms APFS folds, so it only ever refuses more. Trailing dots and
    spaces go because Windows drops them from a name.
    """
    return unicodedata.normalize("NFKC", name).casefold().rstrip(". ")


def feed_dir_problem(root: Path, key: str) -> str | None:
    """Why ``key`` can't name a feed directory under ``root``; None if it can.

    It must be a bare child name -- not absolute, no separator, no NUL,
    and on Windows no colon (a stream) -- that is no symlink and resolves
    to a direct child of ``root`` (not ``root`` itself, where ``""`` and
    ``"."`` resolve, nor its parent, where ``".."`` does), and not the
    export's directory under any spelling a filesystem takes for that
    name, before resolving or after (an NTFS 8.3 short name such as
    ``PUBLIC~1`` resolves to the long name). The text completes "feed id
    ...".
    """
    if (problem := _name_problem(key)) is not None:
        return problem
    target = root / key
    if target.is_symlink():
        return _NOT_A_CHILD
    resolved = target.resolve()
    real_root = root.resolve()
    if resolved == real_root or resolved.parent != real_root:
        return _NOT_A_CHILD
    return _RESERVED if _folded(resolved.name) == EXPORT_DIR else None


def _name_problem(key: str) -> str | None:
    """Why ``key`` itself, before resolving, can't name a feed directory."""
    if "\x00" in key or (_WINDOWS and ":" in key):
        return _NOT_A_CHILD
    candidate = Path(key)
    if candidate.is_absolute() or candidate.name != key:
        return _NOT_A_CHILD
    return _RESERVED if _folded(key) == EXPORT_DIR else None


class DirectoryPurgedError(Exception):
    """A purge invalidated the ticket of a write under its directory."""


@dataclass
class _State:
    generation: int = 0
    workers: int = 0
    purges: int = 0
    removing: bool = False  # a purge's remove() runs: one at a time per key
    ticketed: bool = False  # a ticket was taken: keep the entry for good


# One lock for the whole registry (an RLock: Ticket.stale may run inside a
# wait_for predicate that already holds it). A ticketed directory's state
# is kept for the life of the process (see the module docstring): one per
# directory, never per request, and a generation must never restart under
# a held ticket.
_changed = threading.Condition()
# A directory's registry key: its resolved path's parts, each folded.
type _Key = tuple[str, ...]

_states: dict[_Key, _State] = {}


def _key(path: Path) -> _Key:
    """Return the registry key of a directory: its resolved path's parts, folded.

    ``Path.resolve()`` keeps the spelling it is given on a case-insensitive
    filesystem (APFS, NTFS), where ``MDB-10`` and ``mdb-10`` are one
    directory: folded, they are one entry. On a case-sensitive filesystem
    two such directories share an entry, so a purge of one also waits for
    and interrupts writes in the other: only ever safe. Each part is folded
    on its own: NFKC turns some characters into a separator or dots
    (U+FF0F FULLWIDTH SOLIDUS into ``/``), and folding the whole path made
    the key of such a child of the root the root's -- its purge
    interrupting every feed's writes.
    """
    return tuple(_folded(part) for part in path.resolve().parts)


def _state(key: _Key) -> _State:
    """Return the registry entry for a key (caller holds ``_changed``)."""
    state = _states.get(key)
    if state is None:
        state = _states[key] = _State()
    return state


@dataclass(frozen=True)
class Ticket:
    """The directories one acquisition writes under (keys), with their generations."""

    paths: tuple[_Key, ...]
    generations: tuple[int, ...]

    def stale(self) -> bool:
        """Whether a purge has invalidated this ticket since it was taken."""
        with _changed:
            return self._stale_locked()

    def _stale_locked(self) -> bool:
        return any(
            _state(path).generation != generation
            for path, generation in zip(self.paths, self.generations, strict=True)
        )


def ticket(*paths: Path) -> Ticket:
    """Take a ticket for writing under ``paths``, waiting out a purge of any."""
    keys = tuple(_key(path) for path in paths)
    with _changed:
        _changed.wait_for(lambda: not any(_state(key).purges for key in keys))
        states = [_state(key) for key in keys]
        for state in states:
            state.ticketed = True
        return Ticket(keys, tuple(state.generation for state in states))


def run[T](
    held: Ticket, work: Callable[[], T], discard: Callable[[T], None] | None = None
) -> T:
    """Run one write under ``held``: never while a purge of its directories runs.

    Raises :class:`DirectoryPurgedError` without running ``work`` when a
    purge invalidated the ticket, at once, even while that purge still
    deletes. When one does while ``work`` runs (the purge waits for it),
    the result goes to ``discard`` and the error is raised: nothing
    written under a purged directory is handed on. The discard still
    counts as the write, so the purge deletes only once it is done (an
    index closed first, which Windows needs to delete its file). A discard
    that fails raises :class:`DirectoryPurgedError` from its error.

    It never waits: a purge running under one of ``held``'s directories
    bumped its generation when it began, and :func:`ticket` waits out a
    purge before taking one, so a valid ticket means no purge runs there.
    """
    with _changed:
        if held._stale_locked():
            raise DirectoryPurgedError
        for path in held.paths:
            _state(path).workers += 1
    try:
        result = work()
        if held.stale():
            if discard is not None:
                try:
                    discard(result)
                except Exception as err:
                    # The purge is what the caller must learn of; a close
                    # that failed on the way is chained to it.
                    raise DirectoryPurgedError from err
            raise DirectoryPurgedError
        return result
    finally:
        with _changed:
            for path in held.paths:
                _state(path).workers -= 1
            _changed.notify_all()


def purge(path: Path, remove: Callable[[], None]) -> None:
    """Invalidate the tickets under ``path``, wait out its writes, ``remove()``.

    Two purges of one directory remove one after the other. The entry of a
    directory no ticket was ever taken for is dropped when the last purge
    of it ends: no ticket can be taken while a purge runs, so none holds a
    generation from it.
    """
    key = _key(path)
    with _changed:
        state = _state(key)
        state.generation += 1
        state.purges += 1
        _changed.notify_all()  # a build waiting on its stale() check wakes
    removing = False
    try:
        with _changed:
            _changed.wait_for(lambda: state.workers == 0 and not state.removing)
            state.removing = removing = True
        remove()
    finally:
        with _changed:
            if removing:
                state.removing = False
            state.purges -= 1
            if not (state.purges or state.workers or state.ticketed):
                _states.pop(key, None)
            _changed.notify_all()


def purge_cache(root: Path, feed_id: str | None) -> None:
    """Delete one feed's cached data, or everything under ``root`` when None.

    The work behind :meth:`MobilityFeedsClient.purge_cache`, on a worker
    thread. ``feed_id`` must pass :func:`feed_dir_problem` (ValueError
    otherwise); one with nothing cached is a no-op, as is a ``root`` not
    made yet. Purging everything deletes every directory under ``root``,
    the export's included, and leaves symlinks and files alone.
    """
    if feed_id is not None:
        if (problem := feed_dir_problem(root, feed_id)) is not None:
            raise ValueError(f"feed_id {feed_id!r} {problem}")
        target = root / feed_id
        purge(target, lambda: _remove_tree(target))
        return
    # No exists() check first: a root not made yet still has writers, whose
    # tickets this must invalidate before one makes it and writes there.
    purge(root, lambda: _remove_children(root))


def replace_file(path: Path, data: bytes) -> None:
    """Write ``data`` to ``path`` atomically: a scratch file, then a rename.

    The scratch file sits beside ``path`` (``<name><random>.part``), so the
    rename never crosses filesystems: a reader finds the old bytes or the
    new, never a part. Raises ``OSError`` when it can't be written; the
    scratch file is removed then.
    """
    fd, scratch = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".part")
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
        Path(scratch).replace(path)
    except BaseException:
        Path(scratch).unlink(missing_ok=True)
        raise


def _gone(_function: object, _path: object, exc: BaseException) -> None:
    """Let rmtree pass over what another purge deleted first."""
    if not isinstance(exc, FileNotFoundError):
        raise exc


def _remove_tree(target: Path) -> None:
    # No exists() check first: another purge (of everything, under another
    # key) may delete it between the check and rmtree.
    shutil.rmtree(target, onexc=_gone)


def _remove_children(root: Path) -> None:
    # The directories the library made: never a symlink, which rmtree
    # refuses (an OSError that left every later feed behind) and whose
    # target isn't the cache's to delete.
    try:
        entries = list(root.iterdir())
    except FileNotFoundError:
        return  # not made yet: nothing to delete
    for path in entries:
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path, onexc=_gone)
