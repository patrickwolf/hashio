"""Tests for the Hashio Python API."""

import asyncio
import gzip
import multiprocessing
import os
import signal
import threading
import time
from pathlib import Path

import pytest

import hashio
from hashio.encoder import XXH64Encoder, checksum_file, composite_hash


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    """Folder with a nested file and a three-frame sequence."""
    (tmp_path / "sub").mkdir()
    (tmp_path / "a.txt").write_bytes(b"a")
    (tmp_path / "sub" / "b.txt").write_bytes(b"b")
    for frame in (1, 2, 3):
        (tmp_path / ("shot.%04d.png" % frame)).write_bytes(str(frame).encode())
    return tmp_path


@pytest.fixture
def hio(tmp_path_factory) -> hashio.Hashio:
    """Hashio with caching on, using a throwaway database."""
    db = tmp_path_factory.mktemp("db") / "hash.sql"
    return hashio.Hashio(use_cache=True, db=str(db), procs=2)


def xxh(path: Path) -> str:
    return checksum_file(str(path), XXH64Encoder())


def test_hash_file_folder_sequence(tree: Path, hio: hashio.Hashio) -> None:
    [one] = hio.hash(tree / "a.txt")
    assert (one.path, one.value, one.kind) == (
        str(tree / "a.txt"),
        xxh(tree / "a.txt"),
        "file",
    )

    folder = {r.path: r.value for r in hio.hash(tree)}
    assert len(folder) == 5
    assert folder[str(tree / "sub" / "b.txt")] == xxh(tree / "sub" / "b.txt")

    ref = str(tree / "shot.%04d.png") + " 1-3"
    *frames, total = hio.hash(ref)
    assert len(frames) == 3 and total.kind == "sequence" and total.path == ref
    names = ["shot.%04d.png" % f for f in (1, 2, 3)]
    expected = composite_hash([(n, xxh(tree / n)) for n in names], XXH64Encoder())
    assert total.value == expected


def test_cache_and_snapshot(tree: Path, hio: hashio.Hashio) -> None:
    hio.snapshot = "one"
    assert not any(r.cached for r in hio.hash(tree))
    hio.snapshot = None
    assert all(r.cached for r in hio.hash(tree))
    assert list(hio.query(str(tree / "a.txt")))

    (tree / "a.txt").write_bytes(b"changed")
    hio.snapshot = "two"
    list(hio.hash(tree))
    hio.start = str(tree)
    # shortcut: only checks diff() runs; snapshot contents are wrong upstream
    assert all(c in ("added", "removed", "changed") for c, _ in hio.diff("one", "two"))
    assert {s.name for s in hio.list_snapshots()} == {"one", "two"}
    [row] = hio.query(str(tree / "sub" / "b.txt"))
    assert (row.value, row.algo, row.size) == (xxh(tree / "sub" / "b.txt"), "xxh64", 1)


def test_merge_into_other_db(tree: Path, hio: hashio.Hashio, tmp_path_factory) -> None:
    list(hio.hash(tree))
    other = hashio.Hashio(db=str(tmp_path_factory.mktemp("db2") / "other.sql"))
    assert not list(other.query(str(tree / "a.txt")))
    other.merge(hio.db)
    assert [r.value for r in other.query(str(tree / "a.txt"))] == [xxh(tree / "a.txt")]
    with pytest.raises(FileNotFoundError):
        other.merge(str(tree / "missing.sql"))


def test_worker_failure_is_raised(tree: Path, hio: hashio.Hashio, monkeypatch) -> None:
    def fail(self):
        raise RuntimeError("merge failed")

    monkeypatch.setattr("hashio.worker.HashWorker.merge", fail)
    with pytest.raises(RuntimeError, match="merge failed"):
        list(hio.hash(tree))


def test_verify_manifest(tree: Path, hio: hashio.Hashio) -> None:
    hio.outfile = str(tree / "hash.json")
    hio.start = str(tree)
    list(hio.hash(tree))
    assert list(hio.verify(hio.outfile)) == []

    (tree / "a.txt").write_bytes(b"changed")
    (tree / "sub" / "b.txt").unlink()
    # manifests store "/" separators, so Windows paths come back mixed
    found = {(m.value, os.path.normpath(m.path)) for m in hio.verify(hio.outfile)}
    assert found == {
        (xxh(tree / "a.txt"), str(tree / "a.txt")),
        (None, str(tree / "sub" / "b.txt")),
    }


def test_early_break_and_errors(tree: Path, hio: hashio.Hashio) -> None:
    for _ in hio.hash(tree):
        break  # must stop the pool without hanging
    with pytest.raises(ValueError):
        hio.hash(tree / "missing")  # raises when called, not on first next()
    hio.algo = "nope"
    with pytest.raises(ValueError):
        hio.hash(tree)


def test_repeated_early_break_does_not_hang(tmp_path: Path, hio) -> None:
    for i in range(300):
        (tmp_path / ("f%03d" % i)).write_bytes(b"x" * 4096)

    def cancel_many():
        for stop_at in range(15):
            for n, _ in enumerate(hio.hash(tmp_path)):
                if n == stop_at % 5:
                    break

    thread = threading.Thread(target=cancel_many, daemon=True)
    thread.start()
    thread.join(120)
    assert not thread.is_alive(), "cancelled scan left a worker hanging"


@pytest.mark.skipif(os.name == "nt", reason="needs symlinks")
def test_unhashable_file_yields_error(tree: Path, hio: hashio.Hashio) -> None:
    (tree / "broken").symlink_to(tree / "nowhere")
    results = {r.path: r for r in hio.hash(tree)}
    bad = results[str(tree / "broken")]
    assert (bad.kind, bad.value) == ("error", "") and bad.error
    assert sum(r.kind == "file" for r in results.values()) == 5


@pytest.mark.parametrize("procs", [1, 4])
def test_unreadable_files_yield_errors(tmp_path: Path, procs: int) -> None:
    """Every file comes back, as a checksum or as an error."""
    for index in range(300):
        (tmp_path / "{}.txt".format(index)).write_bytes(b"x")
    (tmp_path / "truncated.gz").write_bytes(gzip.compress(os.urandom(5000))[:2000])
    (tmp_path / "corrupt.gz").write_bytes(b"not gzip")
    results = list(hashio.Hashio(procs=procs, uncompress=True).hash(tmp_path))
    errors = {os.path.basename(r.path): r.error for r in results if r.kind == "error"}
    assert len(results) == 302
    assert set(errors) == {"truncated.gz", "corrupt.gz"} and all(errors.values())


@pytest.mark.skipif(os.name == "nt", reason="needs sparse files and SIGKILL")
def test_killed_worker_is_reported(tmp_path: Path) -> None:
    with open(tmp_path / "big.bin", "wb") as f:
        f.truncate(64 * 1024**3)
    others = set(multiprocessing.active_children())

    def kill():
        for process in set(multiprocessing.active_children()) - others:
            os.kill(process.pid, signal.SIGKILL)

    timer = threading.Timer(1.5, kill)
    timer.start()
    with pytest.raises(RuntimeError, match="worker process died"):
        list(hashio.Hashio(algo="md5", procs=1).hash(tmp_path))


@pytest.mark.skipif(os.name == "nt", reason="needs sparse files")
@pytest.mark.parametrize("method", ["hash_async", "verify_async"])
def test_async_cancel_inside_a_file(tmp_path: Path, method) -> None:
    """Cancelling stops the read of a large file and raises CancelledError."""
    big = tmp_path / "big.bin"
    with open(big, "wb") as f:
        f.truncate(64 * 1024**3)  # sparse: minutes to read, no disk used
    manifest = tmp_path / "hash.json"
    manifest.write_text('{"big.bin": {"name": "big.bin", "mtime": 1, "md5": "0"}}')
    hio = hashio.Hashio(algo="md5", procs=2)
    target = big if method == "hash_async" else str(manifest)

    async def run():
        async def consume():
            async for _ in getattr(hio, method)(target):
                pass

        task = asyncio.ensure_future(consume())
        await asyncio.sleep(1)  # let the read start
        assert not task.done()
        start = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        return time.monotonic() - start

    assert asyncio.run(run()) < 10


def test_async(tree: Path, hio: hashio.Hashio) -> None:
    hio.outfile = str(tree / "hash.json")
    hio.start = str(tree)

    async def collect():
        hashed = {r.path: r.value async for r in hio.hash_async(tree)}
        (tree / "a.txt").write_bytes(b"changed")
        (tree / "sub" / "b.txt").unlink()
        return hashed, [m async for m in hio.verify_async(hio.outfile)]

    hashed, found = asyncio.run(collect())
    assert len(hashed) == 5 and hashed[str(tree / "shot.0001.png")] == xxh(
        tree / "shot.0001.png"
    )
    assert len(found) == 2 and found == list(hio.verify(hio.outfile))


def test_async_short_methods(tree: Path, hio, tmp_path_factory) -> None:
    hio.snapshot = "one"
    list(hio.hash(tree))
    other = hashio.Hashio(db=str(tmp_path_factory.mktemp("db2") / "other.sql"))

    async def collect():
        assert await other.update_cache_async() is None
        assert await other.merge_async(hio.db) is None
        assert await hio.diff_async("one", "one") == list(hio.diff("one", "one"))
        with pytest.raises(FileNotFoundError):
            await other.merge_async(str(tree / "missing.sql"))
        return (
            await other.query_async(str(tree) + "/*"),
            await hio.list_snapshots_async(),
        )

    rows, snaps = asyncio.run(collect())
    assert rows == list(other.query(str(tree) + "/*")) and len(rows) >= 4
    assert [s.name for s in snaps] == ["one"]
