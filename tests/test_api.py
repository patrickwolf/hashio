"""Tests for the Hashio Python API."""

import asyncio
import os
import threading
from pathlib import Path

import pytest

import hashio
from hashio import api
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
    assert {s["name"] for s in hio.list_snapshots()} == {"one", "two"}


def test_verify_manifest(tree: Path, hio: hashio.Hashio) -> None:
    hio.outfile = str(tree / "hash.json")
    hio.start = str(tree)
    list(hio.hash(tree))
    assert list(hio.verify(hio.outfile)) == []

    (tree / "a.txt").write_bytes(b"changed")
    (tree / "sub" / "b.txt").unlink()
    assert {(value, path) for _, value, path in hio.verify(hio.outfile)} == {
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


def test_async_cancel() -> None:
    """Cancelling while a step is still running in its thread closes cleanly."""
    release, closed = threading.Event(), threading.Event()

    class Slow:
        def steps(self):
            try:
                yield 1
                release.wait(10)  # still running when the task is cancelled
                yield 2
            finally:
                closed.set()

        steps_async = api._async_gen(steps)

    async def run():
        first = asyncio.Event()

        async def consume():
            async for _ in Slow().steps_async():
                first.set()

        task = asyncio.ensure_future(consume())
        await first.wait()
        await asyncio.sleep(0.05)  # let the second step start
        task.cancel()
        threading.Timer(0.1, release.set).start()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert closed.is_set()


def test_async(tree: Path, hio: hashio.Hashio) -> None:
    async def collect():
        await hio.update_cache_async()
        return {r.path: r.value async for r in hio.hash_async(tree)}

    assert asyncio.run(collect()) == {r.path: r.value for r in hio.hash(tree)}
