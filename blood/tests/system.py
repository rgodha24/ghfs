"""End-to-end namespace, traffic and shared cache tests, without a mount or the internet."""

from __future__ import annotations

import argparse
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from origin import Origin

MIB = 1024 * 1024
REPO = "octo/example"
README = b"# hello\n"


class Fixture(Origin):
    unavailable = False
    truncated_sha = None
    stop_rest = False
    prepared = None

    def respond(self, method, path, headers, body):
        if self.unavailable:
            return 503, b"", {}
        if self.stop_rest and path.startswith("/repos/"):
            return 429, b"", {"Retry-After": "120"}
        if self.prepared and path in self.prepared:
            return self.prepared[path]
        reply = super().respond(method, path, headers, body)
        if self.truncated_sha and path.endswith((f"/{self.truncated_sha}?recursive=1", "/HEAD?recursive=1")):
            # A prefix ending in the middle of a directory must never be
            # published as a complete, empty listing for that directory.
            partial = json.loads(reply[1])
            partial["tree"] = partial["tree"][:2]
            partial["truncated"] = True
            return 200, json.dumps(partial).encode(), {}
        return reply


class Client:
    def __init__(self, binary, cache, origin):
        self.binary = binary
        self.cache = cache
        # Don't inherit the developer's home, token, git helpers or credentials.
        self.env = dict(origin.env, GHFS_CACHE_DIR=str(cache), PATH="")

    def run(self, *args, code=0, **overrides):
        proc = subprocess.run(
            [self.binary, *args],
            env={**self.env, **overrides},
            check=False,
            capture_output=True,
            timeout=45,
        )
        assert proc.returncode == code, (args, proc.returncode, proc.stdout[:80], proc.stderr[:512])
        if code:
            assert not proc.stdout and proc.stderr
            return proc.stderr
        assert not proc.stderr, proc.stderr
        return proc.stdout

    def info(self, *args):
        return json.loads(self.run("cache", *args, "--json"))

    def check_db(self):
        metrics = self.info()
        files = list((self.cache / "v4").iterdir())
        assert metrics["used_bytes"] <= metrics["limit_bytes"]
        assert sum(p.stat().st_size for p in files) <= metrics["limit_bytes"], files
        db = self.cache / "v4" / "cache.db"
        assert db.stat().st_size == metrics["used_bytes"]
        with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert conn.execute("SELECT count(*) FROM catalog").fetchone()[0] == metrics["entries"]
        return metrics


def cold_start(binary, root, origin):
    # macOS exposes /tmp through a symlink. Race the first lock creation
    # across multiple processes with a similar cache parent on both platforms.
    alias = root / "alias"
    alias.symlink_to(root, target_is_directory=True)
    with ThreadPoolExecutor(8) as pool:
        for index in range(8):
            client = Client(binary, alias / f"cold-{index}", origin)
            ready = Barrier(8, timeout=15)

            def open_cache():
                ready.wait()
                return client.info()

            results = [pool.submit(open_cache) for _ in range(8)]
            for result in results:
                info = result.result()
                assert info["limit_bytes"] == 50 * 1024**3
                assert Path(info["directory"]) == root / f"cold-{index}" / "v4"
            assert client.check_db()["entries"] == 0

    # Only the user-selected parent may contain symlinks.
    target = root / "other"
    target.mkdir(mode=0o700)
    for name in ("v4", "v4/locks", "v4/cache.db"):
        client = Client(binary, root / ("linked-" + Path(name).name), origin)
        link = client.cache / name
        link.parent.mkdir(mode=0o700, parents=True)
        link.symlink_to(target if name == "v4" else target / "file")
        client.run("cache", code=1)
        assert not list(target.iterdir())
    print("Concurrent cache creation, symlinked parents and private cache boundaries passed")


def commands(client, origin):
    run = client.run
    assert b"/mnt/github" in run("--help")
    assert b"Blood" in run("--version")
    for args in (
        ("ls", "._owner/repo"),
        ("cat", "octo/.DS_Store/file"),
        ("stat", "by-ref/octo/repo/._main"),
        ("cat", "octo/repo/file", "--ref", "bad..ref"),
        ("cache", "prune", "oops"),
        ("cache", "limit", "12k"),
        ("cache", "limit", "17t"),
        ("cache", "limit", "18446744073709551616"),
        ("cat", "octo/repo/file", "--length", "-1"),
        ("cat", "octo/repo/file", "--ref", "--offline"),
        ("refresh", "owner/repo", "--offline"),
        ("refresh", "owner/repo/sub"),
        ("refresh", "owner/repo", "--ref", "1" * 40),
    ):
        run(*args, code=2)
    assert not client.cache.exists()
    assert client.info()["limit_bytes"] == 50 * 1024**3
    assert Path(client.info()["directory"]) == client.cache / "v4"
    assert run("cache").decode().splitlines()[0] == str(client.cache / "v4")
    assert client.info("limit", "50g")["limit_bytes"] == 50 * 1024**3
    assert client.info("limit", "64MiB")["limit_bytes"] == 64 * MIB
    run("cache", "limit", "12k", code=2)
    assert client.info()["limit_bytes"] == 64 * MIB
    assert run("ls") == b"by-ref\n" and run("ls", "by-ref") == b""
    assert not origin.calls
    print("CLI grammar, path validation, durable 50g default and empty namespace passed")


def traversal(client, origin):
    run = client.run
    files = {
        "README": README,
        "blank": b"",
        "d0/a": README,
        "link": ("120000", b"README"),
        "bin/run": ("100755", b"#!/bin/sh\n"),
        **{f"d{i}/nested/{i % 7}.txt": f"file {i}\n".encode() for i in range(128)},
    }
    first = origin.add(REPO, files)
    origin.add(REPO, files, "main")
    origin.add(REPO, files, "refs/tags/v1")
    branch = origin.add(REPO, {"README": b"other"}, "feature/100%")
    # Concurrent independent processes all traverse the same uncached repo.
    origin.delay = 0.05
    with ThreadPoolExecutor(16) as pool:
        requests = [pool.submit(run, "cat", "OcTo/ExAmPlE/d0/a") for _ in range(16)]
        assert all(r.result() == README for r in requests)
    origin.delay = 0
    paths = [path for _, path, _ in origin.calls]
    assert paths == [
        f"/repos/{REPO}/git/trees/HEAD?recursive=1",
        f"/{REPO}/{first}/d0/a",
    ], paths
    origin.calls.clear()
    assert run("ls") == b"by-ref\nocto\n"
    assert run("ls", "by-ref") == b"octo\n"
    assert run("ls", "octo") == b"example\n"
    assert run("cat", f"{REPO}/README", "--offline") == README  # same blob, second path
    assert run("cat", f"{REPO}/blank") == b""
    assert run("ls", f"{REPO}/d127/nested", "--offline") == b"1.txt\n"
    assert run("stat", f"{REPO}/bin/run").startswith(b"executable")
    run("stat", f"{REPO}/missing", code=1)
    run("stat", f"{REPO}/README/c", code=1)
    assert run("cat", f"{REPO}/README", "--ref", first, "--offline") == README
    assert not origin.calls
    print("16 cold readers and 258 directories used 1 Trees call and 1 raw transfer")

    assert run("ls", f"by-ref/{REPO}").splitlines() == [b"feature%2F100%25", b"main", b"v1"]
    assert len(origin.calls) == 1 and origin.calls[0][0] == "POST"
    origin.calls.clear()
    for ref, oid in (("feature%2F100%25", branch), ("main", first), ("v1", first)):
        node = json.loads(run("stat", f"by-ref/{REPO}/{ref}", "--json"))
        assert node["commit"] == oid
    assert run("cat", f"{REPO}/README", "--ref", "v1", "--offline") == README
    assert not origin.calls
    assert run("cat", f"by-ref/{REPO}/feature%2F100%25/README") == b"other"
    assert [m for m, _, _ in origin.calls] == ["GET", "GET"]
    origin.calls.clear()
    # Negative lookups are cheap even across CLI invocations.
    for _ in range(3):
        run("ls", "octo/absent", code=1)
        run("stat", f"by-ref/{REPO}/{'0' * 40}", code=1)
        run("stat", f"by-ref/{REPO}/nobody", code=1)
    assert len(origin.calls) == 2, origin.calls
    origin.calls.clear()
    assert run("refresh", REPO).strip().decode() == first
    assert run("cat", f"{REPO}/README", GHFS_HEAD_TTL="0") == README
    assert [m for m, _, _ in origin.calls] == ["POST", "POST"]
    origin.unavailable = True
    assert run("cat", f"{REPO}/README", GHFS_HEAD_TTL="0") == README
    run("refresh", REPO, code=1)
    origin.unavailable = False
    second = origin.add(REPO, {**files, "README": b"moved\n"})
    assert run("refresh", REPO).strip().decode() == second
    assert run("cat", f"{REPO}/README") == b"moved\n"
    assert run("cat", f"{REPO}/README", "--ref", first, "--offline") == README
    origin.calls.clear()
    # Unchanged subtrees survive a ref move.
    assert run("ls", f"{REPO}/d0/nested", "--offline") == b"0.txt\n"
    assert not origin.calls
    print("Ref enumeration, negative caching, Git-only refresh, stale reads and pinned commits passed")


def listing(client, origin):
    # Use enough rows to span the CLI's 64 KiB output buffer in both modes.
    repo = "octo/listing"
    names = [f"file-{i:05d}.txt" for i in range(8192)]
    origin.add(repo, {name: b"value" for name in names})
    origin.calls.clear()

    def change_counter():
        with (client.cache / "v4/cache.db").open("rb") as db:
            db.seek(24)  # SQLite rollback-mode database change counter.
            return int.from_bytes(db.read(4), "big")

    before = change_counter()
    plain = client.run("ls", repo)
    assert plain == "".join(name + "\n" for name in names).encode()
    # The page and its discovery/pointer rows share a transaction. The
    # CLI can flush read hints once on exit. This is an established store.
    assert 1 <= change_counter() - before <= 2
    rows = json.loads(client.run("ls", repo, "--offline", "--json"))
    assert [row["name"] for row in rows] == names
    assert all(row["size"] == 5 and row["mode"] == 0o100400 for row in rows)
    assert origin.calls == [("GET", f"/repos/{repo}/git/trees/HEAD", None)]
    print("8,192 streamed names and JSON rows matched across buffer boundaries. One cold root publication.")


def truncation(client, origin):
    repo = "octo/truncated"
    files = {f"d{i}/nested/f": f"{i}".encode() for i in range(4)}
    sha = origin.add(repo, files)
    origin.truncated_sha = sha
    origin.calls.clear()
    for i in range(4):
        assert client.run("ls", f"{repo}/d{i}/nested") == b"f\n"
    paths = [p for _, p, _ in origin.calls]
    assert paths.count(f"/repos/{repo}/git/trees/HEAD?recursive=1") == 1
    assert len(paths) == 6, paths  # root, rejected recursive root, 4 smaller complete subtrees
    origin.truncated_sha = None
    origin.calls.clear()
    assert client.run("stat", f"{repo}/d0/nested/f", "--offline")
    assert not origin.calls
    # A busy large repository can move between every visit. Suppress that
    # expensive rejected request on new commits, then retry once the hint
    # expires. The hint must never suppress a smaller subtree request.
    files["d0/nested/added"] = b"moved"
    moved = origin.add(repo, files)
    origin.truncated_sha = moved
    assert client.run("ls", f"{repo}/d0/nested", GHFS_HEAD_TTL="0") == b"added\nf\n"
    tree = next(e["sha"] for e in origin.trees[repo, moved] if e["path"] == "d0")
    prefix = f"/repos/{repo}/git/trees/"
    assert [p for m, p, _ in origin.calls if m == "GET"] == [prefix + moved, prefix + tree + "?recursive=1"]
    origin.calls.clear()
    files["d0/nested/new"] = b"new"
    latest = origin.add(repo, files)
    origin.truncated_sha = latest
    assert client.run("refresh", repo).strip() == latest.encode()
    assert client.run("ls", f"{repo}/d0/nested") == b"added\nf\nnew\n"
    assert len(origin.calls) == 3 and all(p != prefix + latest + "?recursive=1" for _, p, _ in origin.calls)
    with sqlite3.connect(client.cache / "v4/cache.db") as db:
        old = str(int(time.time()) - 3601).encode()
        changed = db.execute("UPDATE payload SET data=? WHERE id=(SELECT id FROM catalog WHERE key=?)",
                             (old, f"wide/{repo}".encode()))
        assert changed.rowcount == 1
    origin.truncated_sha = None
    origin.calls.clear()
    files["d0/nested/small"] = b"small"
    latest = origin.add(repo, files)
    assert client.run("ls", f"{repo}/d0/nested", GHFS_HEAD_TTL="0") == b"added\nf\nnew\nsmall\n"
    assert [p for m, p, _ in origin.calls if m == "GET"] == [prefix + latest + "?recursive=1"]
    print("Truncated roots used smaller subtrees across ref moves and retried after the one-hour hint")

    # A reply marked complete can still contradict the verified root.
    # Reject it before overwriting that root or publishing partial pages.
    repo = "octo/inconsistent"
    sha = origin.add(repo, {"wanted/file": b"original", "kept": b"kept"})
    assert client.run("ls", repo) == b"kept\nwanted\n"
    endpoint = f"/repos/{repo}/git/trees/{sha}?recursive=1"
    empty = json.dumps({"sha": sha, "truncated": False, "tree": []}).encode()
    origin.prepared = {endpoint: (200, empty, {})}
    client.run("stat", f"{repo}/wanted/file", code=1)
    assert client.run("ls", repo, "--offline") == b"kept\nwanted\n"
    origin.prepared = None
    assert client.run("stat", f"{repo}/wanted/file")


def recover_sizes(client, origin):
    # A previous REST reserve left these two Git pages without file lengths.
    # Re-enable REST without clearing the data or changing the snapshot.
    repo = "octo/sizes"
    files = {f"dir/{i}": bytes([i]) * (i + 7) for i in range(16)}
    files["root"] = b"root"
    files["known"] = b"known"
    head = origin.add(repo, files)
    tree = next(row["sha"] for row in origin.trees[repo, head] if row["path"] == "dir")
    client.run("ls", f"{repo}/dir", GHFS_NO_REST="1")
    client.run("stat", f"{repo}/known", GHFS_NO_REST="1")
    origin.calls.clear()
    client.run("ls", f"{repo}/dir")
    client.run("stat", f"{repo}/known")
    client.run("stat", f"{repo}/root", "--offline", code=1)
    assert not origin.calls
    origin.delay = 0.02
    with ThreadPoolExecutor(8) as pool:
        rows = list(pool.map(lambda i: client.run("stat", f"{repo}/dir/{i}", "--json"), range(16)))
    origin.delay = 0
    assert [json.loads(r)["size"] for r in rows] == list(range(7, 23))
    assert client.run("stat", f"{repo}/root").startswith(b"file  4 bytes")
    assert origin.calls == [
        ("GET", f"/repos/{repo}/git/trees/{tree}", None),
        ("GET", f"/repos/{repo}/git/trees/{head}", None),
    ], origin.calls
    origin.calls.clear()
    listing = json.loads(client.run("ls", f"{repo}/dir", "--json", "--offline"))
    assert all(row["size"] == int(row["name"]) + 7 for row in listing)
    assert not origin.calls
    print("After REST resumed, 16 concurrent stats shared one size lookup and zero raw HEADs")

    # A temporary outage of the optional endpoint leaves the Git page usable.
    other = "octo/outage"
    head = origin.add(other, {"a": b"one", "b": b"two"})
    client.run("ls", other, GHFS_NO_REST="1")
    endpoint = f"/repos/{other}/git/trees/{head}"
    origin.prepared = {endpoint: (503, b"", {})}
    origin.calls.clear()
    assert client.run("cat", f"{other}/a") == b"one"
    assert client.run("cat", f"{other}/b") == b"two"
    assert [p for _, p, _ in origin.calls if p.startswith("/repos/")] == [endpoint]
    origin.prepared = None


def paused_sizes(binary, root, origin):
    repo = "octo/paused"
    head = origin.add(repo, {"a": b"one", "b": b"two"})
    endpoint = f"/repos/{repo}/git/trees/{head}"
    # A Git page is already usable. A pause during an optional request
    # to restore file sizes must not force the user to retry the first read.
    for status in (403, 429):
        client = Client(binary, root / f"paused-{status}", origin)
        client.run("ls", repo, GHFS_NO_REST="1")
        deadline = int(time.time()) + 120
        headers = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(deadline)}
        origin.prepared = {endpoint: (status, b"", headers if status == 403 else {"Retry-After": "120"})}
        origin.calls.clear()
        assert client.run("cat", f"{repo}/a") == b"one"
        assert json.loads(client.run("stat", f"{repo}/b", "--json"))["size"] == 3
        assert client.info()["retry_at"]["rest"] >= deadline
        assert origin.calls == [
            ("GET", endpoint, None),
            ("GET", f"/{repo}/{head}/a", "bytes=0-1048575"),
            ("HEAD", f"/{repo}/{head}/b", None),
        ], origin.calls
    client = Client(binary, root / "denied", origin)
    client.run("ls", repo, GHFS_NO_REST="1")
    for status in (401, 403):
        origin.prepared = {endpoint: (status, b"forbidden", {})}
        origin.calls.clear()
        client.run("cat", f"{repo}/a", code=1)
        assert origin.calls == [("GET", endpoint, None)], origin.calls
    origin.prepared = None
    print("Optional size updates respected REST pauses and propagated permission errors.")


def stale_sizes(binary, root, origin):
    repo = "octo/lengths"
    small = b"abcde"
    large = b"x" * MIB + b"tail"
    head = origin.add(repo, {"small": small, "large": large})
    # A syntactically valid HEAD can still disagree with the first real GET.
    # Exercise excess and short bodies, a conflicting range total and a 416.
    for i, (name, actual, reported, offset) in enumerate((
        ("small", small, small[:-1], 0),
        ("small", small, small + b"!", 0),
        ("large", large, large[:-1], 0),
        ("small", small, large, MIB),
    )):
        client = Client(binary, root / f"length-{i}", origin)
        client.env["GHFS_NO_REST"] = "1"
        path = f"{repo}/{name}"
        raw = f"/{repo}/{head}/{name}"
        origin.prepared = {raw: (200, reported, {})}
        assert json.loads(client.run("stat", path, "--json"))["size"] == len(reported)
        origin.prepared = None
        origin.calls.clear()
        client.run("cat", path, "--offset", str(offset), "--length", "1", code=1)
        client.run("stat", path, "--offline", code=1)
        assert len(origin.calls) == 1 and origin.calls[0][:2] == ("GET", raw), origin.calls
        assert client.run("cat", path) == actual
        assert client.run("cat", path, "--offline") == actual
    # A service outage says nothing about the validity of this measurement.
    client = Client(binary, root / "length-outage", origin)
    client.env["GHFS_NO_REST"] = "1"
    path = f"{repo}/small"
    before = client.run("stat", path)
    origin.unavailable = True
    client.run("cat", path, code=1)
    origin.unavailable = False
    assert client.run("stat", path, "--offline") == before
    print("Contradictory GETs failed once, discarded the stale HEAD length and recovered on the next read.")


def shared_lengths(client, origin):
    # The first checkout knew sizes through Trees. A second checkout has
    # only Git tree entries, but the exact same content IDs in another repo.
    files = {"small": b"cached bytes", "compressed": b"abc" * 17_000, "exact": b"x" * MIB}
    source, dest = "sizes/source", "sizes/alias"
    origin.add(source, {**files, "large": b"x" * MIB + b"tail"})
    origin.add(dest, {**files, "large": b"x" * MIB + b"tail"})
    for name, data in files.items():
        assert client.run("cat", f"{source}/{name}") == data
    assert client.run("cat", f"{source}/large", "--length", "1") == b"x"
    client.run("ls", dest, GHFS_NO_REST="1")
    origin.calls.clear()
    for name, data in files.items():
        assert client.run("cat", f"{dest}/{name}", "--offline") == data
        assert client.run("cat", f"{dest}/{name}", GHFS_NO_REST="1") == data
    # The first block happens to equal a complete, distinct 1 MiB file.
    client.run("stat", f"{dest}/large", "--offline", code=1)
    assert not origin.calls
    size = client.run("stat", f"{dest}/large", "--json", GHFS_NO_REST="1")
    assert json.loads(size)["size"] == MIB + 4
    assert [m for m, _, _ in origin.calls] == ["HEAD"]
    print("Git-only checkouts reused complete cached blobs offline and rejected a partial file")


def quota(client, origin):
    repo = "octo/pressure"
    files = {f"{i}.bin": bytes([i]) * (600 * 1024) for i in range(8)}
    origin.add(repo, files)
    assert client.info("limit", "4m")["limit_bytes"] == 4 * MIB
    for name, data in files.items():
        assert client.run("cat", f"{repo}/{name}") == data
        client.check_db()
    assert client.run("cat", f"{repo}/7.bin", "--offline") == files["7.bin"]
    client.run("cat", f"{repo}/0.bin", "--offline", code=1)
    client.info("limit", "256k")
    assert client.check_db()["limit_bytes"] == 256 * 1024
    # An item that cannot fit can still be served without caching it.
    assert client.run("cat", f"{repo}/3.bin") == files["3.bin"]
    client.run("cat", f"{repo}/3.bin", "--offline", code=1)
    client.check_db()
    assert client.info("prune")["entries"] == 0
    assert client.check_db()["limit_bytes"] == 256 * 1024
    assert client.run("ls") == b"by-ref\n"
    print("Automatic eviction, immediate live shrink, oversized reads and durable prune passed")


def prune(binary, root, origin):
    client = Client(binary, root / "pruning", origin)
    parent = client.cache
    for flags in (["--dry-run"], []):
        report = json.loads(client.run("prune", "--json", *flags))
        assert report["targets"] == [] and report["dry_run"] == bool(flags)
        assert not parent.exists()
    for args in (["prune", "data"], ["prune", "--dry-run", "--dry-run"], ["cache", "limit", "1g", "--dry-run"]):
        client.run(*args, code=2)
        assert not parent.exists()

    # A shared parent containing arbitrary repos, blobs or another database
    # must not be claimed, including after an interrupted first startup.
    shared = Client(binary, root / "shared", origin)
    for name in ("v3/repos/personal", "v2/blobs", "v4"):
        (shared.cache / name).mkdir(mode=0o700, parents=True)
    for name in ("v3/repos/personal/notes.txt", "v2/blobs/other.db", "v4/cache.db"):
        (shared.cache / name).touch()
    assert not json.loads(shared.run("prune", "--json"))["targets"]
    assert (shared.cache / "v4/cache.db").stat().st_size == 0
    (shared.cache / "v3/blobs").mkdir()
    (shared.cache / "v2/repos").mkdir()
    with sqlite3.connect(shared.cache / "v4/cache.db") as other:
        other.execute("CREATE TABLE notes (item TEXT)")
    assert not json.loads(shared.run("prune", "--json"))["targets"]
    assert (shared.cache / "v2/blobs/other.db").exists()
    assert (shared.cache / "v3/repos/personal/notes.txt").exists()
    assert not (shared.cache / "v4/locks").exists()

    # Older stores have no v4/ or marker file. Only the shipped paths are ours.
    protected = root / "other-data"
    protected.mkdir()
    (protected / "keep").write_bytes(b"unrelated")
    for version in ("v2", "v3"):
        repo = parent / version / "repos/org/repo.git"
        repo.mkdir(parents=True)
        (repo / "object").write_bytes(b"contents")
        (repo / "object").chmod(0o444)
        blobs = parent / version / "blobs/ab"
        blobs.mkdir(parents=True)
        (blobs / ("ab" * 20)).write_bytes(b"file")
        (repo / "link").symlink_to(protected)
    (parent / "v2/notes").write_bytes(b"keep")
    (parent / "v4-neighbor").write_bytes(b"other")
    for name in ("mirrors", "blobs", "worktrees", "locks"):
        (parent / name).mkdir()
        (parent / name / "old").write_bytes(b"a")
    assert b"Would clear" in client.run("prune", "--dry-run")
    assert not (parent / "v4").exists()
    report = json.loads(client.run("prune", "--json"))
    assert {t["path"] for t in report["targets"]} == {
        "v2/repos", "v3/repos", "v2/blobs", "v3/blobs"
    }
    assert not (parent / "v4").exists() and not (parent / "v3").exists()
    assert list((parent / "v2").iterdir()) == [parent / "v2/notes"]
    assert (parent / "mirrors/old").exists() and (parent / "blobs/old").exists()
    assert (protected / "keep").read_bytes() == b"unrelated"

    # Populate a real v4 alongside an older unversioned layout and aliases.
    (parent / "v3").symlink_to(protected)
    (parent / "v2/repos").symlink_to(protected)
    with sqlite3.connect(parent / "ghfs.db") as legacy:
        legacy.execute("CREATE TABLE repos (owner TEXT, repo TEXT, mirror_size_bytes INTEGER)")
    legacy_size = (parent / "ghfs.db").stat().st_size
    (parent / "ghfs.db-journal").touch()
    (parent / "ghfs.db-other").touch()
    client.info("limit", "8m")
    client.info("prune")
    assert (parent / "mirrors/old").exists()
    origin.add("org/prune", {"README": b"cached" * 4096})
    client.run("cat", "org/prune/README")
    origin.stop_rest = True
    try:
        client.run("ls", "new/throttled", code=1)
    finally:
        origin.stop_rest = False
    before = client.info()
    assert before["entries"] > 0 and before["retry_at"]["rest"]
    db = parent / "v4/cache.db"
    state = db.read_bytes()
    calls = list(origin.calls)
    report = json.loads(client.run("prune", "--dry-run", "--json"))
    assert report["dry_run"] and db.read_bytes() == state
    sizes = {item["path"]: item["bytes"] for item in report["targets"]}
    assert sizes == {"v4/cache.db": len(state), "mirrors": 1, "blobs": 1,
                     "worktrees": 1, "locks": 1, "ghfs.db": legacy_size, "ghfs.db-journal": 0}, sizes
    assert "Cleared" in client.run("prune").decode()
    after = client.check_db()
    assert after["entries"] == 0 and after["limit_bytes"] == 8 * MIB
    assert after["retry_at"] == before["retry_at"] and origin.calls == calls
    assert (parent / "v3").is_symlink() and (parent / "v2/repos").is_symlink()
    assert (protected / "keep").read_bytes() == b"unrelated"
    assert (parent / "ghfs.db-other").exists() and (parent / "v4-neighbor").exists()
    assert all(not (parent / path).exists() for path in sizes if path != "v4/cache.db")
    client.run("cat", "org/prune/README", "--offline", code=1)
    print("Prune preview, legacy cleanup, symlink isolation and retained v4 policy passed")


def policy(client, origin):
    # Neither cache pressure nor manual pruning should reset the server's timer.
    origin.stop_rest = True
    origin.calls.clear()
    before = int(time.time())
    assert b"rate limit" in client.run("ls", "new/project", code=1)
    deadline = client.info()["retry_at"]["rest"]
    assert before + 120 <= deadline <= int(time.time()) + 120
    assert client.info("prune")["retry_at"] == {"rest": deadline}
    assert client.info("limit", "64k")["retry_at"] == {"rest": deadline}
    origin.stop_rest = False
    assert b"rate limit" in client.run("ls", "another/project", code=1)
    assert len(origin.calls) == 1, origin.calls
    assert b"paused" in client.run("cache")
    assert b"different origin" in client.run(
        "ls", "octo/example", GHFS_GIT_URL="http://127.0.0.1:1", code=1
    )
    assert client.info()["retry_at"] == {"rest": deadline}
    print("Endpoint cooldown persisted through prune, resize and new processes. Origin isolation passed")


def scale(client, origin, count):
    repo = "large/repo"
    origin.add(repo, {f"src/p{i // 20}/sub/f{i}": str(i).encode() for i in range(count)})
    origin.calls.clear()
    client.info("limit", "64m")
    # Build the large HTTP response outside the timer. Measure the single
    # cold stat from a fresh process. Forking directly from this fixture
    # charges the child for the Python server's pre-exec RSS on Linux.
    base = f"/repos/{repo}/git/trees/"
    paths = [base + "HEAD?recursive=1"]
    origin.prepared = {path: origin.respond("GET", path, {}, b"") for path in paths}
    measure = """
import json, resource, subprocess, sys, time
start = time.monotonic()
proc = subprocess.run(sys.argv[1:], capture_output=True, check=True, timeout=45)
elapsed = time.monotonic() - start
assert proc.stdout and not proc.stderr
usage = resource.getrusage(resource.RUSAGE_CHILDREN)
print(json.dumps((elapsed, usage.ru_utime + usage.ru_stime, usage.ru_maxrss)))
"""
    command = [sys.executable, "-c", measure, client.binary, "stat", f"{repo}/src/p0/sub/f0"]
    elapsed, cpu, rss = json.loads(subprocess.check_output(command, env=client.env, timeout=50))
    origin.prepared = None
    assert origin.calls == [("GET", path, None) for path in paths], origin.calls
    last = count - 1
    assert client.run("stat", f"{repo}/src/p{last // 20}/sub/f{last}", "--offline")
    info = client.check_db()
    if sys.platform == "darwin":
        rss //= 1024
    print(
        f"{count:,} files indexed in {elapsed:.3f}s ({cpu:.3f}s CPU) over 1 loopback GET, "
        f"{info['used_bytes']:,} database bytes, max CLI RSS {rss:,} KiB"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--scale", type=int, default=12000)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp, Fixture() as origin:
        root = Path(temp).resolve(strict=True)
        client = Client(args.binary.resolve(), root / "cache", origin)
        cold_start(client.binary, root, origin)
        commands(client, origin)
        traversal(client, origin)
        listing(client, origin)
        truncation(client, origin)
        recover_sizes(client, origin)
        paused_sizes(client.binary, root, origin)
        stale_sizes(client.binary, root, origin)
        shared_lengths(client, origin)
        quota(client, origin)
        if args.scale:
            scale(client, origin, args.scale)
        prune(client.binary, root, origin)
        policy(client, origin)
