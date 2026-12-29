"""Python API for hashio. Every CLI command is a method on :class:`Hashio`;
the CLI builds a Hashio from its arguments and prints what the methods yield.

>>> h = Hashio(use_cache=True)
>>> for result in h.hash("shots/", "frames/shot.%04d.exr 1001-1100"):
...     print(result.value, result.display)
>>> async for result in h.hash_async("shots/"):
...     print(result.value, result.path)

Every method has an ``_async`` twin. ``hash_async`` and ``verify_async`` stream
their results; the others are awaited and return a list, or None:

>>> rows = await h.query_async("/shots/*")

Settings default to the environment (HASHIO_ALGO, HASHIO_USE_CACHE, HASHIO_DB,
MAX_PROCS, ...) read by :mod:`hashio.config`. Call ``hash`` under
``if __name__ == "__main__":`` in scripts: it starts worker processes.
"""

import functools
import multiprocessing
import os
import threading
from dataclasses import dataclass
from typing import Iterator, NamedTuple, Optional

from hashio import config
from hashio.cache import Cache
from hashio.encoder import (
    composite_hash,
    get_encoder_class,
    verify_caches,
    verify_checksums,
)
from hashio.inputs import resolve_selection
from hashio.worker import HashWorker, Result


def _async(method):
    """Run a short method in a thread: ``rows = await h.query_async(...)``.

    A generator's items come back as a list, read in that one thread because
    SQLite connections cannot move between threads.
    """

    @functools.wraps(method)
    async def wrapper(self, *args, **kwargs):
        import asyncio  # deferred: the CLI never needs it

        def call():
            result = method(self, *args, **kwargs)
            return None if result is None else list(result)

        return await asyncio.get_running_loop().run_in_executor(None, call)

    return wrapper


def _async_gen(method):
    """Stream a generator method from a thread: ``async for x in h.hash_async()``."""

    @functools.wraps(method)
    async def wrapper(self, *args, **kwargs):
        import asyncio  # deferred: the CLI never needs it

        run = asyncio.get_running_loop().run_in_executor
        done = multiprocessing.Event()  # set to stop the method mid-step
        call = functools.partial(method, self, *args, _done=done, **kwargs)
        it = await run(None, call)
        end = object()
        step = None
        try:
            while True:
                step = run(None, next, it, end)
                # shielded: a running step cannot be cancelled, only told to stop
                item = await asyncio.shield(step)
                if item is end:
                    return
                yield item
        finally:
            done.set()
            if step is not None and not step.done():
                # cancelled mid-step: the generator cannot be closed until its
                # step returns; what that step returns or raises is discarded
                await asyncio.wait([step])
                step.exception()
            await run(None, it.close)

    return wrapper


class Mismatch(NamedTuple):
    """A file that failed verification; ``value`` is None when it is missing."""

    algo: str
    value: Optional[str]  # the checksum found now
    path: str


class CacheRow(NamedTuple):
    """One cached checksum, as stored in the cache database."""

    id: int
    path: str
    mtime: float
    algo: str
    value: str
    size: int
    inode: str
    updated_at: float


class Snapshot(NamedTuple):
    """A named snapshot in the cache database."""

    id: int
    name: str
    path: str
    created_at: float


class Change(NamedTuple):
    """A path that differs between two snapshots."""

    change: str  # "added", "removed" or "changed"
    path: str


def common_root(paths) -> str:
    """Return the folder shared by ``paths``, used as the scan label and root."""
    if len(paths) == 1:
        return paths[0]
    try:
        return os.path.commonpath(
            [p if os.path.isdir(p) else os.path.dirname(p) for p in paths]
        )
    except ValueError:  # inputs on different Windows drives
        return os.getcwd()


@dataclass
class Hashio:
    """Hashio settings plus one method per CLI command.

    Field names match the CLI argument names, so the CLI passes its parsed
    arguments straight in. Set them in the constructor or as attributes.
    """

    algo: str = config.DEFAULT_ALGO
    procs: int = config.MAX_PROCS
    use_cache: bool = config.DEFAULT_USE_CACHE
    db: str = config.DEFAULT_DB_PATH
    outfile: Optional[str] = None
    start: Optional[str] = None
    snapshot: Optional[str] = None
    force: bool = False
    uncompress: bool = False

    def hash(self, *paths, _done=None) -> Iterator[Result]:
        """Hash files, folders, wildcards, or pyseq sequences (``hashio PATH``).

        Yields one ``Result`` per file as it finishes, then one result with
        ``kind="sequence"`` per sequence holding its aggregate checksum.
        A file that could not be hashed yields a result with ``kind="error"``,
        an empty ``value`` and the reason in ``error``.
        Writes ``outfile``, the cache and ``snapshot`` when those are set.

        :raises RuntimeError: at the end, if a worker process died and files
            are missing from the results
        :raises ValueError: when called, on missing inputs or an unknown
            algorithm; while iterating, on a sequence whose frames could not
            all be hashed
        """
        if not get_encoder_class(self.algo):
            raise ValueError(f"Unsupported algorithm: {self.algo}")
        selection = resolve_selection(paths or [os.getcwd()])
        if selection.sequences and self.algo == "null":
            raise ValueError(
                "Sequence aggregates require a checksum algorithm, not null"
            )
        return self._hash(selection, _done)

    def _hash(self, selection, done) -> Iterator[Result]:
        """Run the scan for ``hash``, which validates before returning this."""
        frames = {f for group in selection.sequences.values() for f in group}
        frame_hashes = {}

        results = multiprocessing.Queue()
        worker = HashWorker(
            path=common_root(selection.paths),
            paths=selection.paths,
            result_queue=results,
            console_roots=selection.console_roots,
            outfile=self.outfile,
            procs=self.procs,
            start=self.start,
            algo=self.algo,
            snapshot=self.snapshot,
            force=self.force,
            uncompress=self.uncompress,
            use_cache=self.use_cache or bool(self.snapshot),
            db=self.db,
            done=done,
        )
        failure = []

        def run():
            try:
                worker.run()
            except BaseException as error:  # re-raised in the caller's thread
                failure.append(error)
            finally:
                results.put(None)  # every worker has exited: no more results

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        received = 0
        batch = ()
        try:
            while batch is not None:
                received += len(batch)
                for result in batch:
                    if result.kind == "file" and result.path in frames:
                        frame_hashes[result.path] = result
                    yield result
                batch = results.get()
        finally:
            if batch is not None:  # consumer stopped early or was interrupted
                # graceful cancel: worker.stop() kills processes that may hold
                # the shared lock; keep draining so none block on exit
                worker.done.set()
                while results.get() is not None:
                    pass
            thread.join()
            results.close()  # ends this process's feeder thread for the queue
        if failure:
            raise failure[0]
        if received != worker.found.value:
            raise RuntimeError(
                "A worker process died before finishing; results are incomplete"
            )

        aggregates = []
        for reference, group in selection.sequences.items():
            missing = [f for f in group if f not in frame_hashes]
            if missing:
                raise ValueError(
                    "Cannot aggregate {}: {} frame(s) were not hashed (missing, "
                    "ignored, unreadable, or selected as output)".format(
                        reference, len(missing)
                    )
                )
            entries = [(os.path.basename(f), frame_hashes[f].value) for f in group]
            value = composite_hash(entries, get_encoder_class(self.algo)())
            size = sum(frame_hashes[f].size for f in group)
            aggregates.append(
                Result(reference, value, self.algo, size, False, reference, "sequence")
            )
        yield from aggregates

    def verify(
        self, manifest: str, other: Optional[str] = None, _done=None
    ) -> Iterator[Mismatch]:
        """Check a manifest against disk, or two manifests (``--verify``).

        Manifest paths are resolved against ``start``, or the manifest's
        folder when ``start`` is unset; ``hash`` writes them relative to
        ``start`` or the current folder, so set ``start`` for both.

        :yields: a ``Mismatch(algo, value, path)`` for each mismatch;
            ``value`` is ``None`` when the file is missing
        """
        if other is None:
            found = verify_checksums(
                manifest,
                start=self.start,
                uncompress=self.uncompress,
                missing=True,
                done=_done,
            )
        else:
            found = verify_caches(manifest, other)
        yield from (Mismatch(*item) for item in found)

    def query(self, path: str, since: Optional[str] = None) -> Iterator[CacheRow]:
        """Yield a ``CacheRow`` per cache entry for ``path`` (``--query``)."""
        cache = Cache(self.db)
        try:
            yield from (CacheRow(*row) for row in cache.query(path, self.algo, since))
        finally:
            cache.close()

    def list_snapshots(self) -> Iterator[Snapshot]:
        """Yield a ``Snapshot`` per cache snapshot (``--list-snapshots``)."""
        cache = Cache(self.db)
        try:
            yield from (Snapshot(**snap) for snap in cache.list_snapshots())
        finally:
            cache.close()

    def diff(self, snapshot1: str, snapshot2: str) -> Iterator[Change]:
        """Yield a ``Change(change, path)`` between two snapshots under ``start``.

        ``change`` is "added", "removed" or "changed".
        """
        root = os.path.abspath(self.start or os.getcwd())
        cache = Cache(self.db)
        try:
            changes = cache.diff_snapshots(snapshot1, snapshot2, force=self.force)
        finally:
            cache.close()
        for change in ("added", "removed", "changed"):
            for path in changes[change]:
                try:
                    if os.path.commonpath([os.path.abspath(path), root]) == root:
                        yield Change(change, path)
                except ValueError:  # different Windows drives
                    continue

    def merge(self, other_db: str) -> None:
        """Merge another cache database into ``db`` (``--merge``)."""
        if not os.path.exists(other_db):
            raise FileNotFoundError(f"Cache file not found: {other_db}")
        cache = Cache(self.db)
        try:
            cache.merge(other_db)
        finally:
            cache.close()

    def update_cache(self) -> None:
        """Apply cache schema updates and indexes (``--update-cache``)."""
        Cache(self.db).close()  # Cache() runs the schema update on open

    hash_async = _async_gen(hash)
    verify_async = _async_gen(verify)
    query_async = _async(query)
    list_snapshots_async = _async(list_snapshots)
    diff_async = _async(diff)
    merge_async = _async(merge)
    update_cache_async = _async(update_cache)
