# Python API

## Hashio class

Every CLI command is a method on `Hashio`. Settings are attributes, with
defaults read from the environment (`HASHIO_ALGO`, `HASHIO_USE_CACHE`,
`HASHIO_DB`, `MAX_PROCS`, ...). The CLI builds a `Hashio` from its arguments
and prints what the methods yield, so both always offer the same features.

```python
from hashio import Hashio

h = Hashio(use_cache=True, procs=8)   # or set later: h.algo = "sha256"

for result in h.hash("shots/", "frames/shot.%04d.exr 1001-1100"):
    print(result.value, result.display, result.cached)
# one Result per file as it finishes, then one per sequence with
# kind="sequence" holding the aggregate checksum; a file that could not be
# hashed comes back with kind="error" and the reason in result.error

for algo, value, path in h.verify("hash.json"): ...    # --verify; value is None if missing
for row in h.query("/shots/*"): ...                    # -q
for change, path in h.diff("snap1", "snap2"): ...      # --diff
for snap in h.list_snapshots(): ...                    # --list-snapshots
h.merge("other.sql")                                   # --merge
h.update_cache()                                       # --update-cache
```

Everything yielded is a named tuple, so it unpacks as above and also reads by
name or converts with `._asdict()`: `Result` (`path`, `value`, `algo`, `size`,
`cached`, `display`, `kind`, `error`), `Mismatch` (`algo`, `value`, `path`),
`CacheRow` (`id`, `path`, `mtime`, `algo`, `value`, `size`, `inode`,
`updated_at`), `Change` (`change`, `path`) and `Snapshot` (`id`, `name`,
`path`, `created_at`).

The two methods that can run for minutes, `hash` and `verify`, have async twins,
`hash_async` and `verify_async`. Snapshots are taken by `hash_async` when
`snapshot` is set:

```python
async for result in h.hash_async("shots/"):
    print(result.value, result.path)
```

The other methods are usually short database calls. To keep an event loop free,
run them in a thread with `asyncio.to_thread` (Python 3.9+). `query`, `diff` and
`list_snapshots` are generators, so collect them with `list` inside the thread:

```python
import asyncio

rows = await asyncio.to_thread(lambda: list(h.query("/shots/*")))
changes = await asyncio.to_thread(lambda: list(h.diff("snap1", "snap2")))
snaps = await asyncio.to_thread(lambda: list(h.list_snapshots()))
await asyncio.to_thread(h.merge, "other.sql")
await asyncio.to_thread(h.update_cache)
```

On Python 3.8, use `await asyncio.get_running_loop().run_in_executor(None, call)`
with the same function or lambda as `call`.

| Setting | CLI flag | Default |
|---|---|---|
| `algo` | `-a` | `$HASHIO_ALGO` (xxh64) |
| `procs` | `-p` | `$MAX_PROCS` (1) |
| `use_cache` | `--cache` / `--no-cache` | `$HASHIO_USE_CACHE` (off) |
| `db` | `--db` | `$HASHIO_DB` |
| `outfile` | `-o` | none |
| `start` | `-r` | current directory |
| `snapshot` | `--snapshot` | none |
| `force` | `-f` | False |
| `uncompress` | `--uncompress` | False |

Breaking out of a `hash()` loop, or cancelling a task iterating `hash_async()`
or `verify_async()`, stops the work cleanly, even part way through a large file. Bad inputs raise `ValueError` when `hash()` is called.
Manifest paths are written relative to `start` (default: the current folder) and
verified against `start` (default: the manifest's folder), so set `start` when
the two differ. Put code that calls `hash()` under `if __name__ == "__main__":`
in scripts.

## Generate a Manifest

```python
from hashio.worker import HashWorker

worker = HashWorker(path, outfile="hash.json")
worker.run()
```

## Verify a Manifest

```python
from hashio.encoder import verify_checksums

for algo, value, miss in verify_checksums("hash.json"):
    print(f"{algo} {miss}")
```

## Hash a Folder

```python
from hashio.encoder import XXH64Encoder, checksum_folder

encoder = XXH64Encoder()
value = checksum_folder(folder, encoder)
```

## Hash a Sequence or Selection

```python
from hashio.inputs import resolve_inputs
from hashio.worker import HashWorker

paths = resolve_inputs(["frames/shot.%08d.png 1001-1010"])
worker = HashWorker(
    path="frames", paths=paths, outfile="hashes.json", start="frames", procs=4
)
worker.run()
```

`resolve_inputs` accepts literal paths, pyseq references, and wildcards, returning
unique absolute paths for per-file hashing. Use `resolve_selection` from the same
module to retain sequence groups in its `sequences` mapping, as the CLI does
when computing aggregate checksums. `HashWorker.paths` selects inputs for a shared pool;
`path` supplies the scan label and snapshot root. Put process-starting code under
`if __name__ == "__main__":` when calling it from a Python script.
