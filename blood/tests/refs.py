"""Exercise changing Git refs on loopback, with optional real Git HTTP and scratch mount."""

import argparse
import json
import os
import random
import sqlite3
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from git_http import GitHttpServer, git
from origin import Origin, packet
from system import Client

REPO = "owner/project"
BY_REF = "by-ref/" + REPO
BRANCH = "refs/heads/topic"
TAG = "refs/tags/topic"
GIT = f"/{REPO}.git/git-upload-pack"
TREES = f"/repos/{REPO}/git/trees/"


class Refs(Origin):
    fail_trees = False
    git_error = None

    def populate(self):
        self.main = self.add(REPO, {"src/file": b"default"})
        self.refs[REPO, "refs/heads/main"] = self.main
        self.branch = self.add(REPO, {"src/file": b"branch"}, BRANCH)
        self.refs[REPO, "refs/heads/topic-extra"] = self.main
        self.refs[REPO, "refs/heads/feature/x%"] = self.main
        self.release = self.add(REPO, {"src/file": b"release"}, TAG)
        self.tag = self.add_tag(REPO, self.release)
        self.refs[REPO, TAG] = self.tag

    def respond(self, method, path, headers, body):
        if path == "/owner/absent.git/git-upload-pack":
            return 401, b"", {}
        if self.git_error and path == GIT:
            return self.git_error, b"", {}
        if self.fail_trees and path.startswith(TREES):
            return 503, b"", {}
        code, data, fields = super().respond(method, path, headers, body)
        if body.startswith(packet("command=ls-refs")) and packet("peel") in body:
            ref = f"{self.tag} {TAG}"
            data = data.replace(packet(ref), packet(f"{ref} peeled:{self.release}"))
        return code, data, fields

    def expect(self, *paths):
        expected = [("POST" if path == GIT else "GET", path, None) for path in paths]
        assert self.calls == expected, (self.calls, expected)
        self.calls.clear()


def commit(client, path=REPO, *args):
    return json.loads(client.run("stat", path, *args, "--json"))["commit"]


def missing_repo(binary, root, origin, mounted):
    for status in (401, 404):
        missing = Client(binary, root / f"not-found-{status}", origin)
        origin.git_error = status
        for _ in range(4):
            assert b"credentials" not in missing.run("ls", BY_REF, code=1)
        missing.run("stat", BY_REF, code=1)
        missing.run("ls", REPO, GHFS_NO_REST="1", code=1)
        origin.expect(GIT)

    denied = Client(binary, root / "forbidden", origin)
    origin.git_error = 403
    for _ in range(2):
        assert b"denied" in denied.run("ls", BY_REF, code=1)
    origin.git_error = None
    assert b"topic" in denied.run("ls", BY_REF).splitlines()
    origin.expect(GIT, GIT, GIT)
    assert commit(denied) == origin.main
    for status in (403, 404):
        origin.git_error = status
        denied.run("ls", BY_REF, GHFS_HEAD_TTL="0", code=1)
        assert commit(denied, REPO, "--offline") == origin.main
        assert denied.run("ls", "owner", "--offline") == b"project\n"
    origin.git_error = None
    origin.expect(TREES + "HEAD", GIT, GIT)
    print("Anonymous Git 401 and 404 misses used one POST each, 403s retried and HEAD survived Git errors")

    removed = Client(binary, root / "removed", origin)
    sibling = origin.add("owner/survivor", {"f": b"ok"})
    assert commit(removed, "owner/survivor") == sibling
    origin.expect("/repos/owner/survivor/git/trees/HEAD")
    assert commit(removed) == origin.main
    assert b"topic" in removed.run("ls", BY_REF).splitlines()
    owners = ("owner", "by-ref/owner")
    # Enumerating discovered names should not promote every HEAD in the LRU.
    with closing(sqlite3.connect(removed.cache / "v4/cache.db")) as db:
        newest = db.execute("SELECT max(tick) FROM catalog").fetchone()
        for owner in owners:
            assert removed.run("ls", owner, "--offline") == b"project\nsurvivor\n"
        assert db.execute("SELECT max(tick) FROM catalog").fetchone() == newest
    origin.git_error = 404
    removed.run("refresh", REPO, code=1)
    origin.git_error = None
    for command in ("stat", "ls"):
        assert b"no such file" in removed.run(command, BY_REF, code=1)
    for owner in owners:
        assert removed.run("ls", owner, "--offline") == b"survivor\n"
    origin.expect(TREES + "HEAD", GIT, GIT)
    if mounted:
        from mount import mount

        point = root / "removed-mnt"
        point.mkdir()
        env = dict(removed.env, PATH=os.environ["PATH"])
        with mount(binary, point, env):
            for owner in owners:
                with os.scandir(point / owner) as rows:
                    entries = {row.name: row.stat() for row in rows}
                assert set(entries) == {"survivor"}
            assert not (point / REPO).exists() and not (point / BY_REF).exists()
        origin.expect()

        # Age the cached miss past its 15 s TTL without delaying the suite.
        # Both paths must recheck it before trusting a surviving marker.
        origin.git_error = 404
        for path in (REPO, BY_REF):
            with closing(sqlite3.connect(removed.cache / "v4/cache.db")) as db:
                key = f"ref/{REPO}/HEAD".encode()
                row, data = db.execute(
                    "SELECT id,data FROM payload JOIN catalog USING(id) WHERE key=?", (key,)
                ).fetchone()
                at = json.loads(data)["at"]
                old = data.replace(str(at).encode(), str(at - 60).encode(), 1)
                assert len(old) == len(data) and json.loads(old)["at"] == at - 60
                db.execute("UPDATE payload SET data=? WHERE id=?", (old, row))
                db.commit()
            with mount(binary, point, env):
                for owner in owners:
                    assert os.listdir(point / owner) == ["survivor"]
                origin.expect()
                assert not (point / path).exists()
            origin.expect(GIT)
        origin.git_error = None
    # The same commit can reappear without downloading its tree again.
    assert removed.run("refresh", REPO).strip().decode() == origin.main
    origin.expect(GIT)
    for owner in owners:
        assert removed.run("ls", owner, "--offline") == b"project\nsurvivor\n"
    if mounted:
        with mount(binary, point, env, "--offline"):
            for owner in owners:
                assert sorted(os.listdir(point / owner)) == ["project", "survivor"]
                assert (point / owner / "project").is_dir()
    origin.expect()
    print("Both owner listings hid a deleted repository until the same cached commit returned")


def owner_metadata(binary, root, origin):
    from mount import mount

    client = Client(binary, root / "metadata", origin)
    dot = origin.add("owner/.github", {"file": b"profile"})
    origin.refs["owner/.github", "refs/heads/main"] = dot
    pin = origin.add("owner/pinned", {"file": b"pin"})
    assert commit(client, f"by-ref/owner/pinned/{pin}") == pin
    assert client.run("ls", "by-ref/owner/.github") == b"main\n"
    assert b"main" in client.run("ls", BY_REF).splitlines()
    origin.calls.clear()
    point = root / "metadata-mnt"
    point.mkdir()
    env = dict(client.env, PATH=os.environ["PATH"])
    with mount(binary, point, env):
        # A long owner listing stats every discovered repo. Reading directory
        # attributes alone must not fetch the default tree for any of them.
        for prefix in ("owner", "by-ref/owner"):
            with os.scandir(point / prefix) as entries:
                attrs = {entry.name: entry.stat() for entry in entries}
            assert set(attrs) == {".github", "pinned", "project"}
            if prefix == "owner":
                assert all(value.st_mtime_ns > 0 for value in attrs.values())
        for prefix in ("", "by-ref", "owner", "by-ref/owner", BY_REF):
            for probe in (".DS_Store", "._name", ".git", ".GIT"):
                assert not (point / prefix / probe).exists()
        assert b"offline" in client.run("stat", REPO, "--offline", code=1)
        origin.expect()
        assert not (point / "owner/unknown").exists()
        origin.expect("/repos/owner/unknown/git/trees/HEAD")
        assert commit(client, "owner/.github") == dot
        origin.expect("/repos/owner/.github/git/trees/HEAD")
        assert os.listdir(point / REPO) == ["src"]
        origin.expect(TREES + "HEAD")
        assert (point / "owner/pinned/file").read_bytes() == b"pin"
        origin.expect("/repos/owner/pinned/git/trees/HEAD", f"/owner/pinned/{pin}/file")
    print("Owner metadata used zero requests and deferred each default tree to its first actual read")


def evicted_parents(binary, root, origin, mounted):
    client = Client(binary, root / "evicted", origin)
    client.info("limit", "512k")
    run = client.run
    pin = f"{BY_REF}/{origin.main}/src/file"
    origin.add("owner/catalog", {"file": b"catalog"}, "branch")
    catalog = "by-ref/owner/catalog"
    proof = origin.add("owner/proof", {"file": b"proof"})
    snapshot = f"by-ref/owner/proof/{proof}"
    assert run("cat", pin) == b"default"
    assert run("ls", catalog) == b"branch\n"
    assert commit(client, snapshot) == proof
    assert run("ls", "owner") == b"catalog\nproject\nproof\n"

    # Keep the requested contents hot, letting the independent repository
    # discovery entries age out under ordinary automatic eviction.
    rng = random.Random(42)
    files = {str(i): rng.randbytes(12000) for i in range(32)}
    origin.add("fill/data", files)
    for name, data in files.items():
        assert run("cat", "fill/data/" + name) == data
        assert run("cat", pin, "--offline") == b"default"
        assert run("ls", catalog, "--offline") == b"branch\n"
        assert commit(client, snapshot, "--offline") == proof
        if not run("ls", "owner", "--offline"):
            break
    else:
        raise AssertionError("cache pressure did not evict discovery entries")

    # An unavailable ref listing must not poison the still-usable pin.
    origin.calls.clear()
    origin.git_error = 404
    run("ls", BY_REF, code=1)
    origin.git_error = None
    origin.expect(GIT)
    for parent in (BY_REF, catalog, "by-ref/owner/proof"):
        assert run("stat", parent, "--offline").startswith(b"directory")
        assert run("stat", parent).startswith(b"directory")
    if mounted:
        from mount import mount

        point = root / "evicted-mnt"
        point.mkdir()
        env = dict(client.env, PATH=os.environ["PATH"])
        with mount(binary, point, env, "--offline"):
            assert (point / pin).read_bytes() == b"default"
            assert os.listdir(point / catalog) == ["branch"]
            assert (point / snapshot).is_dir()
    origin.expect()
    print("Cached pins and ref catalogs survived discovery eviction without an extra HEAD lookup")


def catalog_refresh(binary, root, mounted):
    started, release = threading.Event(), threading.Event()

    class SlowCatalog(Refs):
        def respond(self, method, path, headers, body):
            if path == GIT and packet("ref-prefix refs/heads/") in body:
                started.set()
                if not release.wait(15):
                    return 503, b"", {}
            return super().respond(method, path, headers, body)

    with SlowCatalog() as origin, ThreadPoolExecutor(max_workers=8) as pool:
        origin.populate()
        client = Client(binary, root / "catalog-refresh", origin)
        run = client.run
        initial = b"feature%2Fx%25\nmain\ntopic\ntopic-extra\n"
        cold = [pool.submit(run, "ls", BY_REF) for _ in range(8)]
        try:
            assert started.wait(5) and not any(reader.done() for reader in cold)
        finally:
            release.set()
        assert all(reader.result(timeout=5) == initial for reader in cold)
        origin.expect(GIT)

        # Direct stale listings wait for the new catalog. Fresh and offline
        # readers can keep using the last generation during that request.
        started.clear()
        release.clear()
        origin.refs[REPO, "refs/heads/from-cli"] = origin.main
        direct = pool.submit(run, "ls", BY_REF, GHFS_HEAD_TTL="0")
        try:
            assert started.wait(5)
            for options in ([], ["--offline"]):
                assert pool.submit(run, "ls", BY_REF, *options).result(timeout=3) == initial
            assert not direct.done()
        finally:
            release.set()
        current = initial.replace(b"main\n", b"from-cli\nmain\n")
        assert direct.result(timeout=5) == current
        origin.expect(GIT)
        print("Eight cold listings shared one call and a direct refresh left cached listings available")
        if not mounted:
            return

        from mount import mount

        point = root / "catalog-mnt"
        point.mkdir()
        env = dict(client.env, PATH=os.environ["PATH"], GHFS_HEAD_TTL="0")
        started.clear()
        release.clear()
        origin.refs[REPO, "refs/heads/from-mount"] = origin.main
        with mount(binary, point, env):
            try:
                first = pool.submit(os.listdir, point / BY_REF)
                assert started.wait(5)
                # Start later readers only once the worker holds the fetch lock.
                readers = [first] + [pool.submit(os.listdir, point / BY_REF) for _ in range(6)]
                for reader in readers:
                    assert sorted(reader.result(timeout=3)) == current.decode().splitlines()
                assert pool.submit(run, "ls", BY_REF, "--offline").result(timeout=3) == current
                origin.expect(GIT)
            finally:
                release.set()
            deadline = time.monotonic() + 5
            while b"from-mount" not in run("ls", BY_REF, "--offline").splitlines():
                if time.monotonic() >= deadline:
                    raise AssertionError("mount did not publish the background ref catalog")
                time.sleep(0.02)
        origin.expect()
        print("Mounted readers returned stale names during one blocked refresh and published the new listing")


def discovery(binary, root, origin):
    path = f"{REPO}/src/file"
    client = Client(binary, root / "head", origin)
    assert commit(client, path) == origin.main
    origin.expect(TREES + "HEAD?recursive=1")
    assert client.run("refresh", REPO).strip().decode() == origin.main
    origin.expect(GIT)
    origin.refs[REPO, "HEAD"] = origin.branch
    assert client.run("refresh", REPO).strip().decode() == origin.branch
    assert commit(client) == origin.branch
    assert commit(client, path, "--offline", "--ref", origin.main) == origin.main
    origin.expect(GIT, TREES + origin.branch)
    origin.refs[REPO, "HEAD"] = origin.main

    probe = Client(binary, root / "probe", origin)
    assert probe.run("stat", BY_REF).startswith(b"directory")
    origin.expect(GIT)
    assert commit(probe, path) == origin.main
    origin.expect(TREES + origin.main + "?recursive=1")
    for pin in (origin.release, origin.tag):
        client = Client(binary, root / pin, origin)
        assert commit(client, path, "--ref", pin) == origin.release
        assert commit(client, path, "--ref", pin, "--offline") == origin.release
        origin.expect(GIT, TREES + origin.release + "?recursive=1")
    print("One cold nested Trees call, one Git probe per pin or parent, zero offline traffic")


def tag_types(binary, root, origin):
    tree = origin.trees[REPO, origin.main][0]["sha"]
    blob = origin.trees[REPO, tree][0]["sha"]
    saved = origin.refs.copy()
    origin.refs[REPO, "refs/tags/tree-only"] = tree
    origin.refs[REPO, "refs/tags/blob-only"] = blob
    origin.refs[REPO, "refs/tags/release"] = origin.release
    origin.refs[REPO, "refs/tags/same"] = origin.main
    client = Client(binary, root / "types", origin)
    run = client.run
    names = run("ls", BY_REF)
    assert b"release" in names.splitlines() and run("ls", BY_REF, "--offline") == names
    assert b"offline" in run("stat", REPO, "--ref", "release", "--offline", code=1)
    origin.expect(GIT)

    # Peeled tags, lightweight aliases and full IDs share one type check.
    aliases = ["release", "refs/tags/release", TAG, origin.release]
    origin.delay = 0.05
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = pool.map(lambda name: commit(client, REPO, "--ref", name), aliases * 2)
        assert list(results) == [origin.release] * 8
    origin.delay = 0
    origin.expect(GIT)
    assert run("ls", BY_REF, GHFS_HEAD_TTL="0") == names
    for name in aliases:
        assert commit(client, REPO, "--ref", name, "--offline") == origin.release
    assert commit(client, REPO, "--ref", "main") == origin.main
    assert commit(client, REPO, "--ref", "same", "--offline") == origin.main
    origin.expect(GIT)

    # A transient failure must not publish an unchecked, stale target.
    origin.git_error = 503
    run("stat", REPO, "--ref", "tree-only", GHFS_HEAD_TTL="0", code=1)
    origin.git_error = None
    assert b"offline" in run("stat", REPO, "--ref", "tree-only", "--offline", code=1)
    origin.expect(GIT)
    for name, oid in (("tree-only", tree), ("blob-only", blob)):
        for alias in (name, "refs/tags/" + name, oid):
            run("stat", REPO, "--ref", alias, code=1)
            run("ls", REPO, "--ref", alias, GHFS_NO_REST="1", code=1)
        origin.expect(GIT)

    direct = Client(binary, root / "direct", origin)
    direct.run("ls", REPO, "--ref", "refs/tags/tree-only", code=1)
    direct.run("stat", REPO, "--ref", tree, code=1)
    origin.expect(GIT, GIT)

    # Refreshing a branch can also update its same-named tag's old pointer.
    # The new tag target wasn't the object fetched by that refresh.
    moved = Client(binary, root / "moved", origin)
    assert commit(moved, REPO, "--ref", TAG) == origin.release
    assert commit(moved, REPO, "--ref", TAG, "--offline") == origin.release
    origin.expect(GIT, GIT, TREES + origin.release)
    origin.refs[REPO, TAG] = tree
    assert moved.run("refresh", REPO, "--ref", BRANCH).strip().decode() == origin.branch
    assert b"offline" in moved.run("stat", REPO, "--ref", TAG, "--offline", code=1)
    origin.expect(GIT, TREES + origin.branch)
    moved.run("stat", REPO, "--ref", TAG, code=1)
    origin.expect(GIT)
    origin.refs = saved
    print("Tag aliases and pins shared one check, non-commit targets failed before directory reads")


def changes(binary, root, origin):
    client = Client(binary, root / "changes", origin)
    run = client.run
    short = BY_REF + "/topic"
    names = [b"feature%2Fx%25", b"main", b"topic", b"topic-extra"]
    assert run("ls", BY_REF).splitlines() == names
    origin.expect(GIT)
    assert commit(client, short) == commit(client, REPO, "--ref", BRANCH) == origin.branch
    origin.expect()
    assert commit(client, BY_REF + "/refs%2Ftags%2Ftopic") == origin.release
    origin.expect(GIT)
    assert commit(client, REPO, "--ref", TAG) == origin.release
    assert b"offline" in run("stat", short + "/src/file", "--offline", code=1)
    origin.expect()
    assert run("cat", short + "/src/file") == b"branch"
    origin.expect(TREES + origin.branch + "?recursive=1", f"/{REPO}/{origin.branch}/src/file")
    assert run("cat", REPO + "/src/file", "--ref", TAG) == b"release"
    origin.expect(TREES + origin.release + "?recursive=1", f"/{REPO}/{origin.release}/src/file")

    # The Git ref moves before the tree is available. Failed refreshes must
    # leave the complete previous snapshot visible through every alias.
    assert run("refresh", REPO, "--ref", "topic").strip().decode() == origin.branch
    origin.refs[REPO, BRANCH] = origin.main
    origin.fail_trees = True
    run("refresh", REPO, "--ref", BRANCH, code=1)
    assert run("cat", short + "/src/file", GHFS_HEAD_TTL="0") == b"branch"
    assert commit(client, REPO, "--ref", BRANCH, "--offline") == origin.branch
    assert run("cat", short + "/src/file", "--offline") == b"branch"
    origin.expect(GIT, GIT, TREES + origin.main, GIT, TREES + origin.main + "?recursive=1")
    origin.fail_trees = False

    # Each refresh and listing can occur in the same second. A stale exact
    # pointer must never mask a newer observation of its short name, or vice versa.
    assert run("refresh", REPO, "--ref", BRANCH).strip().decode() == origin.main
    assert commit(client, short) == origin.main
    assert commit(client, REPO, "--ref", TAG) == origin.release
    assert run("ls", BY_REF).splitlines() == names
    origin.expect(GIT, TREES + origin.main)
    del origin.refs[REPO, BRANCH]
    assert run("ls", BY_REF, GHFS_HEAD_TTL="0").splitlines() == names
    assert commit(client, short) == origin.release
    run("stat", REPO, "--ref", BRANCH, code=1)
    assert run("cat", REPO + "/src/file", "--ref", origin.branch, "--offline") == b"branch"
    origin.expect(GIT)

    del origin.refs[REPO, TAG]
    run("refresh", REPO, "--ref", TAG, code=1)
    assert b"topic" not in run("ls", BY_REF).splitlines()
    run("stat", short, code=1)
    run("stat", REPO, "--ref", TAG, code=1)
    origin.expect(GIT)
    origin.refs[REPO, BRANCH] = origin.branch
    assert run("refresh", REPO, "--ref", "topic").strip().decode() == origin.branch
    assert run("ls", BY_REF).splitlines() == names
    assert commit(client, REPO, "--ref", BRANCH) == origin.branch
    origin.expect(GIT)
    print("Branch/tag collisions, peeled IDs, exact updates, deletions and immutable snapshots passed")

    fresh = Client(binary, root / "missing", origin)
    fresh.run("stat", BY_REF + "/new", code=1)
    origin.refs[REPO, "refs/heads/new"] = origin.main
    fresh.run("stat", BY_REF + "/new", code=1)
    origin.expect(GIT)
    assert b"new" in fresh.run("ls", BY_REF).splitlines()
    assert commit(fresh, BY_REF + "/new") == origin.main
    origin.expect(GIT)
    print("A fresh listing superseded a negative lookup without an extra Git request")


def real_git(binary, root, mounted):
    work = root / "work"
    bare = root / "remote" / (REPO + ".git")
    work.mkdir()
    bare.parent.mkdir(parents=True)
    git(work, "init", "-q", "-b", "main", "--object-format=sha1")

    def rev(name):
        return git(work, "rev-parse", name).strip().decode()

    def add(name):
        (work / name).write_text(name)
        git(work, "add", name)
        git(work, "commit", "-qm", name)
        return rev("HEAD")

    release = add("release")
    git(work, "tag", "-am", "annotated", "topic")
    tag = rev(TAG)
    branch = add("branch")
    git(work, "branch", "topic")
    git(work, "branch", "topic-extra")
    main = add("main")
    git(work, "clone", "--bare", "-q", str(work), str(bare))
    git(bare, "config", "uploadpack.allowFilter", "true")
    git(bare, "config", "uploadpack.allowAnySHA1InWant", "true")

    with Origin() as origin, closing(GitHttpServer(root / "remote", root / "git.log")) as server:
        origin.env.update(GHFS_GIT_URL=server.url, GHFS_NO_REST="1")
        offset = 0

        def wants(*expected):
            nonlocal offset
            rows = server.snapshot()[offset:]
            offset += len(rows)
            assert all(row["method"] == "POST" and row["path"] == GIT for row in rows)
            assert [row["wants"] for row in rows] == list(expected), rows
            assert not origin.calls, origin.calls

        client = Client(binary, root / "git", origin)
        run = client.run
        assert run("stat", BY_REF).startswith(b"directory")
        assert commit(client) == main
        assert run("ls", BY_REF).splitlines() == [b"main", b"topic", b"topic-extra"]
        assert commit(client, REPO, "--ref", "topic") == branch
        assert commit(client, REPO, "--ref", TAG) == release
        wants([], [], [release])
        git(bare, "symbolic-ref", "HEAD", BRANCH)
        assert run("refresh", REPO).strip().decode() == branch
        assert run("ls", REPO).splitlines() == [b"branch", b"release"]
        wants([], [branch], [rev(BRANCH + "^{tree}")])
        git(bare, "symbolic-ref", "HEAD", "refs/heads/main")
        git(bare, "update-ref", BRANCH, main)
        assert run("refresh", REPO, "--ref", BRANCH).strip().decode() == main
        assert commit(client, BY_REF + "/topic") == main
        wants([], [main], [rev("main^{tree}")])
        git(bare, "update-ref", "-d", BRANCH)
        run("ls", BY_REF, GHFS_HEAD_TTL="0")
        run("stat", REPO, "--ref", BRANCH, code=1)
        assert commit(client, BY_REF + "/topic") == release
        wants([])
        for pin in (release, tag):
            pinned = Client(binary, root / ("git-" + pin), origin)
            assert pinned.run("ls", REPO, "--ref", pin) == b"release\n"
            assert commit(pinned, REPO, "--ref", pin, "--offline") == release
            wants([pin], [rev(TAG + "^{tree}")])
        tree, blob = rev("main^{tree}"), rev("main:main")
        git(bare, "update-ref", "refs/tags/tree-only", tree)
        git(bare, "update-ref", "refs/tags/blob-only", blob)
        git(bare, "tag", "-am", "tree tag", "annotated-tree", tree)
        assert b"annotated-tree" in run("ls", BY_REF, GHFS_HEAD_TTL="0").splitlines()
        wants([])
        for name in ("annotated-tree", "refs/tags/tree-only", tree, "blob-only", blob):
            run("stat", REPO, "--ref", name, code=1)
        wants([tree], [blob])
        if mounted:
            from mount import mount

            # Consecutive ancestors exercise real multi-row shallow-info.
            versions = []
            parent = main
            for i in range(24):
                parent = git(bare, "commit-tree", tree, "-p", parent, "-m", f"v{i}").strip().decode()
                versions.append(parent)
                git(bare, "update-ref", f"refs/tags/v{i:02d}", parent)
            # A tree and its child blob can be requested together. Git's
            # tree:0 filtering can then omit the child even when explicit.
            git(bare, "update-ref", "refs/tags/v08-blob", blob)
            git(bare, "update-ref", "refs/tags/v08-tree", tree)
            point = root / "mnt"
            refs = point / BY_REF
            env = dict(origin.env, GHFS_CACHE_DIR=str(root / "git-scan"), PATH=os.environ["PATH"])
            with mount(binary, point, env):
                assert "v23" in os.listdir(refs)
                wants([], [])
                for i in range(len(versions)):
                    assert (refs / f"v{i:02d}").is_dir()
                wants([versions[0]], [versions[1]], versions[2:9] + [blob, tree] + versions[9:16], versions[16:])
                assert (refs / versions[9]).is_dir()
                wants()
                assert not (refs / "v08-tree").exists() and not (refs / "v08-blob").exists()
                retries = [row["wants"] for row in server.snapshot()[offset:]]
                assert len(retries) <= 2 and all(ids in ([tree], [blob]) for ids in retries)
                wants(*retries)
                # The same tree remains valid as a verified commit's root.
                assert sorted(os.listdir(refs / "v09")) == ["branch", "main", "release"]
                wants([tree])
            print("git-http-backend verified 24 mounted tag targets in four fetches")
    print("git-http-backend proved exact ref, HEAD and annotated pin behavior with zero REST or CDN calls")


def tag_scan(binary, root):
    from mount import mount
    from origin import object_pack

    class Tags(Origin):
        def respond(self, method, path, headers, body):
            if path == GIT and body.count(b"0032want ") > 1:
                targets = [part[:40].decode() for part in body.split(b"0032want ")[1:]]
                self.batches.append(targets)
                # A perfectly good pack for the wrong ID must not seed the cache.
                objects = targets[::-1]
                if self.mode == "filtered":
                    objects.pop()  # Omit the selected ID. Retry it in isolation.
                elif self.mode == "wrong":
                    objects = [self.unwanted]
                data = object_pack([self.git_object(REPO, oid) for oid in objects])
                return 200, data, {"Content-Type": "application/x-git-upload-pack-result"}
            return super().respond(method, path, headers, body)

    with Tags() as origin:
        head = origin.add(REPO, {"src/file": b"default"})
        origin.unwanted = origin.add(REPO, {"file": b"wrong"}, "other")
        tree = origin.trees[REPO, head][0]["sha"]
        blob = origin.trees[REPO, tree][0]["sha"]
        ids = [origin.add(REPO, {"file": bytes([i])}, f"refs/tags/v{i}") for i in range(9)]
        for name, oid in (("v3-copy", ids[3]), ("v4-known", head), ("v5-tree", tree), ("v5-blob", blob)):
            origin.refs[REPO, "refs/tags/" + name] = oid
        point = root / "mnt"
        refs = point / BY_REF
        for mode, requests in (("valid", 6), ("filtered", 7), ("wrong", 12)):
            origin.mode = mode
            origin.batches.clear()
            origin.calls.clear()
            client = Client(binary, root / f"tag-scan-{mode}", origin)
            env = dict(client.env, PATH=os.environ["PATH"])
            with mount(binary, point, env):
                assert "v8" in os.listdir(refs)
                assert len(origin.calls) == 2 and not origin.batches
                assert (refs / ids[1]).is_dir()  # A pin is independent of scan order.
                for i in range(8, -1, -1):
                    assert (refs / f"v{i}").is_dir()
                    if i >= 7:
                        assert not origin.batches
                assert origin.batches == [[ids[6], tree, blob, ids[5], ids[4], ids[3], ids[2], ids[0]]]
                # Rejecting the pack retries only the requested ID and pauses grouping.
                assert len(origin.calls) == requests, origin.calls
                assert not (refs / "v5-tree").exists() and not (refs / "v5-blob").exists()
                assert len(origin.calls) == requests + (2 if mode == "wrong" else 0), origin.calls
            assert b"offline" in client.run("stat", REPO, "--ref", origin.unwanted, "--offline", code=1)
            assert commit(client, REPO, "--ref", ids[4], "--offline") == ids[4]
    print("Reverse tag scans reused proofs, rejected non-commits and recovered from an unrelated pack")


def scratch_mount(binary, root, origin):
    from mount import MAC, mount

    point = root / "mnt"
    point.mkdir()
    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "mounted"), PATH=os.environ["PATH"])
    refs = point / BY_REF
    tree = origin.trees[REPO, origin.main][0]["sha"]
    origin.refs[REPO, "refs/tags/tree-only"] = tree
    with mount(binary, point, env):
        missing = point / "by-ref/owner/absent"
        for _ in range(2):
            try:
                missing.stat()
            except FileNotFoundError:
                continue
            raise AssertionError("an anonymous Git 401 must read as ENOENT")
        assert origin.calls == [("POST", "/owner/absent.git/git-upload-pack", None)], origin.calls
        origin.calls.clear()
        assert refs.is_dir()
        origin.expect(GIT)
        assert sorted(os.listdir(refs)) == ["feature%2Fx%25", "main", "topic", "topic-extra", "tree-only"]
        origin.expect(GIT)
        # READDIR alone must not create a disk record for each target.
        db = root / "mounted/v4/cache.db"
        with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            assert not conn.execute("SELECT 1 FROM catalog WHERE CAST(key AS TEXT) LIKE 'time/%'").fetchone()
        assert not (refs / "tree-only").exists() and not (refs / tree).exists()
        origin.expect(GIT)
        assert (refs / "topic").is_dir() and (refs / "refs%2Ftags%2Ftopic").is_dir()
        origin.expect(GIT)
        assert (refs / "topic/src/file").read_bytes() == b"branch"
        assert (refs / "refs%2Ftags%2Ftopic/src/file").read_bytes() == b"release"
        assert [p for _, p, _ in origin.calls if not p.startswith(TREES)] == [
            f"/{REPO}/{sha}/src/file" for sha in (origin.branch, origin.release)
        ], origin.calls
        if not MAC:
            # The catalog contains no direct pointer for topic. Rebuilding
            # that catalog must not make a stable file appear to change.
            origin.calls.clear()
            topic = refs / "topic"
            file = topic / "src/file"
            before = file.stat()
            assert before.st_mtime_ns > 0
            assert topic.stat().st_mtime_ns == before.st_mtime_ns
            assert (refs / origin.branch / "src/file").stat().st_mtime_ns == before.st_mtime_ns
            assert os.listdir(point / "owner") == ["project"]
            assert (point / REPO).stat().st_mtime_ns > 0
            origin.expect()
            time.sleep(1.1)  # Expire FUSE's attributes and cross the one-second clock boundary.
            client = Client(binary, root / "mounted", origin)
            assert b"topic" in client.run("ls", BY_REF, GHFS_HEAD_TTL="0").splitlines()
            assert "topic" in os.listdir(refs)
            assert topic.stat().st_mtime_ns == before.st_mtime_ns
            after = file.stat()
            assert os.path.samestat(before, after) and after.st_mtime_ns == before.st_mtime_ns
            origin.expect(GIT)
            print("FUSE discovery and unchanged ref refreshes kept stable file IDs and mtimes")
    origin.calls.clear()
    with mount(binary, point, env, "--offline"):
        assert (refs / "topic/src/file").read_bytes() == b"branch"
        assert (refs / "refs%2Ftags%2Ftopic/src/file").read_bytes() == b"release"
        origin.expect()
    del origin.refs[REPO, "refs/tags/tree-only"]
    print("Scratch mount probed and enumerated with one Git request each, offline remount read both targets")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--git", action="store_true", help="also use a local git-http-backend")
    parser.add_argument("--mount", action="store_true", help="also run a scratch mount")
    args = parser.parse_args()
    binary = args.binary.resolve()
    with tempfile.TemporaryDirectory() as temp, Refs() as origin:
        # macOS reports the canonical /private/... path in the mount table.
        root = Path(temp).resolve()
        origin.populate()
        missing_repo(binary, root, origin, args.mount)
        evicted_parents(binary, root, origin, args.mount)
        catalog_refresh(binary, root, args.mount)
        discovery(binary, root, origin)
        tag_types(binary, root, origin)
        if args.mount:
            owner_metadata(binary, root, origin)
            scratch_mount(binary, root, origin)
            tag_scan(binary, root)
        changes(binary, root, origin)
        if args.git:
            real_git(binary, root, args.mount)
