"""Tests for --json output and CLI exit codes."""

import json
import importlib
from pathlib import Path


def main(argv):
    # other tests reload hashio modules, so look cli up at call time
    return importlib.import_module("hashio.cli").main(argv)


def run(capsys, *argv):
    """Run the CLI and return (exit code, parsed JSON lines)."""
    code = main(list(argv))
    out = capsys.readouterr().out
    return code, [json.loads(line) for line in out.splitlines() if line]


def test_hash_json_lines(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_bytes(b"a")
    (tmp_path / "b.txt").write_bytes(b"b")
    code, lines = run(capsys, "--json", "--no-cache", "-p", "2", "-vv", str(tmp_path))
    assert code == 0
    files = [line for line in lines if line["kind"] == "file"]
    assert sorted(Path(f["path"]).name for f in files) == ["a.txt", "b.txt"]
    assert lines[-1]["kind"] == "summary"
    assert lines[-1]["files"] == 2 and lines[-1]["bytes"] == 2


def test_hash_json_default_is_summary_only(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_bytes(b"a")
    (tmp_path / "b.txt").write_bytes(b"b")
    code, lines = run(capsys, "--json", "--no-cache", "-p", "2", str(tmp_path))
    assert code == 0
    assert [line["kind"] for line in lines] == ["summary"]


def test_verify_exit_codes(tmp_path: Path, capsys) -> None:
    data = tmp_path / "data"
    data.mkdir()
    (data / "a.txt").write_bytes(b"a")
    manifest = tmp_path / "hash.json"
    args = ["--no-cache", "-p", "2", "-o", str(manifest), "--start", str(data)]
    assert main(args + [str(data)]) == 0
    capsys.readouterr()

    verify = ["--json", "--verify", str(manifest), "--start", str(data)]
    code, lines = run(capsys, *verify)
    assert code == 0
    assert lines == [{"kind": "summary", "mismatches": 0}]

    (data / "a.txt").write_bytes(b"changed")
    code, lines = run(capsys, *verify)
    assert code == 1
    assert [line["kind"] for line in lines] == ["mismatch", "summary"]
    assert lines[-1]["mismatches"] == 1

    (data / "a.txt").unlink()
    code, lines = run(capsys, *verify)
    assert code == 1
    assert lines[0]["value"] is None and lines[-1]["mismatches"] == 1

    code, _ = run(capsys, "--verify", str(tmp_path / "missing.json"))
    assert code == 2


def test_errors_go_to_stderr(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_bytes(b"a")
    assert main(["--json", "-a", "nope", str(tmp_path)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Unsupported algorithm" in captured.err


def test_list_snapshots_json(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_bytes(b"a")
    db = str(tmp_path / "cache.sql")
    assert main(["--db", db, "--snapshot", "one", "-p", "2", str(tmp_path)]) == 0
    capsys.readouterr()
    code, lines = run(capsys, "--json", "--db", db, "--list-snapshots")
    assert code == 0
    assert [(s["kind"], s["name"]) for s in lines] == [("snapshot", "one")]
