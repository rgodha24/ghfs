"""Exercise low REST budget and explicit Git-only operation without live GitHub."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from mount import mount
from origin import Origin, object_id, packet
from system import Client

REPO = "owner/project"
LARGE = bytes(range(256)) * 4096 + b"tail"
TEXT = b"hello, lazy reader\n"
LONG = "folder" * 13 + "/" + "x" * 120
FILES = {
    "README": TEXT,
    "duplicate": TEXT,
    "run": ("100755", b"#!/bin/sh\n"),
    "alias": ("120000", b"README"),
    "empty": b"",
    "module": ("160000", b"submodule"),
    "src/large": LARGE,
    "src/private": b"invisible",
    "src/new": b"new",
    LONG: b"long name",
}


class BudgetOrigin(Origin):
    remaining = 100
    allowance = None
    reset = 0
    hide = False
    reject_head = False
    initial_reply = None

    def respond(self, method, path, headers, body):
        if self.initial_reply is not None and method == "GET" and not path.startswith("/repos/"):
            return self.initial_reply
        if self.hide and path.endswith("/private"):
            return 404, b"", {}
        if self.reject_head and method == "HEAD":
            return 429, b"", {"Retry-After": "120"}
        code, data, extra = super().respond(method, path, headers, body)
        if path.startswith("/repos/"):
            extra["X-RateLimit-Remaining"] = str(self.remaining)
            if self.allowance is not None:
                extra["X-RateLimit-Limit"] = str(self.allowance)
            extra["X-RateLimit-Reset"] = str(self.reset)
        return code, data, extra

    def rest(self):
        return [p for _, p, _ in self.calls if p.startswith("/repos/")]


def fixture(origin):
    origin.batch = True
    origin.calls.clear()
    origin.tree_wants.clear()
    origin.batches.clear()
    origin.remaining = 100
    origin.reset = int(time.time()) + 1000
    head = origin.add(REPO, FILES)
    origin.add(REPO, FILES, "main")
    origin.add(REPO, {"README": b"on branch"}, "br/100%")
    origin.add(REPO, FILES, "refs/tags/v1")
    return head


def direct(binary, root, origin):
    head = fixture(origin)
    client = Client(binary, root / "direct", origin)
    run = client.run
    run("ls", REPO, GHFS_NO_REST="maybe", code=1)
    assert not origin.calls
    client.env["GHFS_NO_REST"] = "1"
    rows = json.loads(run("ls", REPO, "--json"))
    known = {row["name"]: row["size"] for row in rows}
    assert known["README"] is None and known["alias"] is None
    assert known["src"] == known["module"] == 0
    assert len(origin.calls) == 3 and len(origin.tree_wants) == 1
    assert run("ls", f"{REPO}/src").splitlines() == [b"large", b"new", b"private"]
    assert len(origin.tree_wants) == 2 and len(origin.calls) == 4
    assert not origin.batches and all(m == "POST" for m, _, _ in origin.calls)

    origin.calls.clear()
    origin.delay = 0.025
    with ThreadPoolExecutor(12) as pool:
        assert all(data == TEXT for data in pool.map(lambda _: run("cat", f"{REPO}/README"), range(12)))
    origin.delay = 0
    assert origin.calls == [("GET", f"/{REPO}/{head}/README", "bytes=0-1048575")], origin.calls
    assert run("cat", f"{REPO}/duplicate", "--offline") == TEXT
    assert run("cat", f"{REPO}/empty") == run("cat", f"{REPO}/module") == b""
    assert len(origin.calls) == 1
    origin.calls.clear()
    assert run("cat", f"{REPO}/src/large", "--offset", str(1 << 20)) == b"tail"
    assert [m for m, _, _ in origin.calls] == ["HEAD", "GET"]
    assert origin.calls[-1][-1] == "bytes=1048576-1048579"
    assert run("cat", f"{REPO}/alias") == b"README"
    assert origin.batches[-1] == (REPO, [object_id("blob", b"README")])
    origin.hide = True
    assert run("cat", f"{REPO}/src/private") == b"invisible"
    origin.hide = False
    assert run("cat", f"by-ref/{REPO}/br%2F100%25/README") == b"on branch"
    assert run("cat", f"by-ref/{REPO}/v1/README") == TEXT
    assert run("cat", f"{REPO}/README", "--ref", head, "--offline") == TEXT
    assert not origin.rest(), origin.calls

    # Rate limiting the raw origin stops further size probes as well as GETs.
    origin.calls.clear()
    origin.reject_head = True
    for _ in range(2):
        assert b"rate limit" in run("stat", f"{REPO}/src/new", code=1)
    assert len(origin.calls) == 1 and origin.calls[0][0] == "HEAD"
    assert run("cat", f"{REPO}/README") == TEXT
    assert client.info()["retry_at"].keys() == {"raw"}
    origin.reject_head = False
    print("Git-only listings, ranges, symlinks, private fallback, shared first block and raw cooldown passed.")


def initial_block(binary, root, origin):
    head = fixture(origin)
    client = Client(binary, root / "initial", origin)
    client.env["GHFS_NO_REST"] = "1"
    client.run("ls", REPO)
    origin.calls.clear()
    path = f"{REPO}/README"
    span = "bytes=0-1048575"
    expected = ("GET", f"/{REPO}/{head}/README", span)
    exact = f"bytes 0-{len(TEXT) - 1}/{len(TEXT)}"
    for reply in (
        (206, TEXT, {}),
        (206, TEXT, {"Content-Range": exact, "content-range": exact}),
        (206, TEXT, {"Content-Range": "bytes 1-19/20"}),
        (206, TEXT, {"Content-Range": "bytes 0-18/*"}),
        (206, TEXT, {"Content-Range": "bytes 0-18/9223372036854775808"}),
        (206, TEXT, {"Content-Range": "bytes 0-18/20"}),
        (206, TEXT[:-1], {"Content-Range": exact}),
        (206, b"!" + TEXT[1:], {"Content-Range": exact}),
        (200, TEXT, {"Content-Range": exact}),
        (200, b"!" + TEXT[1:], {}),
        (200, LARGE, {}),
    ):
        origin.initial_reply = reply
        client.run("cat", path, code=1)
        client.run("stat", path, "--offline", code=1)
        assert origin.calls == [expected], (reply[0], reply[2], origin.calls)
        origin.calls.clear()
    # A server ignoring the range is safe for a verified whole small file.
    origin.initial_reply = (200, TEXT, {})
    assert client.run("cat", path, "--offset", "2", "--length", "4") == TEXT[2:6]
    assert client.run("cat", path, "--offline") == TEXT
    assert origin.calls == [expected]
    origin.initial_reply = None

    for quota in ("50g", "64k"):
        client.info("prune")
        client.info("limit", quota)
        origin.calls.clear()
        name = f"{REPO}/src/large"
        assert client.run("cat", name, "--offset", "9") == LARGE[9:]
        calls = [(m, r) for m, _, r in origin.calls if m != "POST"]
        assert calls == [("GET", span), ("GET", "bytes=1048576-1048579")], calls
        if quota == "50g":
            assert client.run("cat", name, "--offline") == LARGE
        client.check_db()
    print("Git-only cat learned lengths from verified reads and avoided duplicate GETs at the minimum quota.")


def reserve(binary, root, origin, allowance=None, threshold=5):
    fixture(origin)
    origin.allowance = allowance
    client = Client(binary, root / f"reserve-{allowance}", origin)
    repos = [f"owner/project{i}" for i in range(9)]
    for repo in repos:
        origin.add(repo, FILES)
    origin.remaining = threshold + 1
    client.run("ls", repos[0])
    assert client.info()["rest_reserve_until"] == 0
    origin.remaining = threshold
    origin.calls.clear()
    origin.delay = 0.02
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda repo: client.run("cat", f"{repo}/README"), repos[1:]))
    assert results == [TEXT] * 8
    origin.delay = 0
    assert len(origin.rest()) == 1, origin.calls
    info = client.info()
    assert info["rest_reserve_until"] == origin.reset and not info["retry_at"]
    assert client.info("prune")["rest_reserve_until"] == origin.reset
    assert client.info("limit", "1m")["rest_reserve_until"] == origin.reset
    origin.calls.clear()
    assert client.run("cat", f"{REPO}/README") == TEXT
    assert not origin.rest()
    # Advance the stored deadline without a slow or flaky sleep.
    with sqlite3.connect(client.cache / "v4/cache.db") as db:
        db.execute("UPDATE policy SET reserve_until=?", (int(time.time()) - 1,))
    assert client.info()["rest_reserve_until"] == 0
    origin.remaining = threshold + 1
    client.run("ls", repos[0])
    assert len(origin.rest()) == 1
    # A shared IP can jump straight to zero. A successful last point
    # still enables Git metadata and a hard REST cooldown simultaneously.
    origin.remaining = 0
    client.run("ls", repos[1])
    info = client.info()
    assert info["rest_reserve_until"] == origin.reset == info["retry_at"]["rest"]
    origin.calls.clear()
    assert client.run("cat", f"{repos[2]}/README") == TEXT
    assert not origin.rest()
    print(f"Eight cold readers shared one final REST call. Reserve of {threshold} points survived prune and resize.")


def burst(binary, root, origin):
    # Simulate other tools using the same authenticated budget. Every
    # CLI process must see the first response's balance, including after
    # several intervening requests. Do not contact the rate_limit endpoint.
    fixture(origin)
    origin.allowance = 5000
    origin.remaining = 4999
    client = Client(binary, root / "burst", origin)
    repos = [f"batch/project{i}" for i in range(15)]
    for repo in repos:
        origin.add(repo, FILES)
    client.run("ls", repos[0])
    origin.remaining = 4701
    client.run("ls", repos[1])
    assert not client.info()["rest_reserve_until"] and len(origin.rest()) == 2
    origin.remaining = 4700
    origin.calls.clear()
    origin.delay = 0.01
    start = int(time.time())
    try:
        with ThreadPoolExecutor(8) as pool:
            rows = list(pool.map(lambda repo: client.run("cat", f"{repo}/README"), repos[2:10]))
    finally:
        origin.delay = 0
    assert rows == [TEXT] * 8 and len(origin.rest()) == 1, origin.calls
    info = client.info()
    until = info["rest_reserve_until"]
    assert start + 60 <= until <= int(time.time()) + 60 and not info["retry_at"], info
    assert client.info("prune")["rest_reserve_until"] == until
    assert client.info("limit", "1m")["rest_reserve_until"] == until
    origin.calls.clear()
    assert client.run("cat", f"{repos[10]}/README") == TEXT and not origin.rest()

    # A different window, a larger remaining count and a new allowance
    # cannot continue the prior downward trend. The next sharp drop can.
    with sqlite3.connect(client.cache / "v4/cache.db") as db:
        db.execute("UPDATE policy SET reserve_until=0")
    for repo, delta, allowance, balance in (
        (repos[11], 0, 5000, 4600),
        (repos[12], 1, 5000, 4200),
        (repos[13], 0, 5000, 4800),
        (repos[14], 0, 1000, 999),
    ):
        origin.reset += delta
        origin.allowance, origin.remaining = allowance, balance
        client.run("ls", repo)
        assert not client.info()["rest_reserve_until"]
    assert len(origin.rest()) == 4, origin.calls
    client.check_db()
    print("A fast drop in the shared budget switched eight processes to Git after one REST response.")


def mixed_burst(binary, root):
    class MeteredOrigin(BudgetOrigin):
        allowance = remaining = 5000

        def respond(self, method, path, headers, body):
            if path.startswith("/repos/"):
                self.remaining -= 1
            return super().respond(method, path, headers, body)

    with MeteredOrigin() as origin:
        origin.reset = int(time.time()) + 3600
        origin.server.RequestHandlerClass.disable_nagle_algorithm = True
        client = Client(binary, root / "mixed-cache", origin)
        client.info("limit", "1m")
        point = root / "mixed-mnt"
        point.mkdir()
        repos = [f"owner/project{i}" for i in range(320)]
        for repo in repos:
            origin.add(repo, {"README": TEXT})

        def read(index):
            repo = repos[index]
            if index % 2:
                assert os.listdir(point / repo) == ["README"]
            else:
                assert client.run("ls", repo) == b"README\n"

        env = dict(client.env, PATH=os.environ["PATH"])
        with mount(binary, point, env), ThreadPoolExecutor(12) as pool:
            list(pool.map(read, range(len(repos))))
        info = client.check_db()
        assert len(origin.rest()) == 300 and len(origin.tree_wants) == 20, (len(origin.rest()), info)
        assert not origin.batches and all(m == "POST" or p.startswith("/repos/") for m, p, _ in origin.calls)
        assert info["rest_reserve_until"] > int(time.time()) and not info["retry_at"], info
    print("CLI and FUSE shared 300 REST requests, then listed 20 new repositories using only Git metadata.")


def search_parents(binary, root):
    """A lookup above the search root can be a genuine repository."""
    class SearchOrigin(BudgetOrigin):
        third = threading.Event()
        overlap = False

        def respond(self, method, path, headers, body):
            if method == "POST":
                if path == "/search/.ignore.git/git-upload-pack":
                    self.overlap = self.third.wait(timeout=2)
                    return 401, b"Repository not found.", {}
                if path == "/search/.gitignore.git/git-upload-pack":
                    self.third.set()
                    return 403, b"", {}
                if path == "/search/.rgignore.git/git-upload-pack":
                    return 401, b"Repository not found.", {}
                if path.startswith("/missing/"):
                    return 401, b"", {}  # Anonymous smart HTTP challenge.
                if path.startswith("/denied/"):
                    return 403, b"", {}
                if path.startswith("/paused/"):
                    return 429, b"", {"Retry-After": "120"}
            return super().respond(method, path, headers, body)

    names = [".ignore", ".rgignore", ".gitignore"]
    with SearchOrigin() as origin:
        point = root / "search-mnt"
        point.mkdir()
        client = Client(binary, root / "search-cache", origin)
        env = dict(client.env, PATH=os.environ["PATH"])
        for name in names:
            origin.add(f"live/{name}", {".ignore": name.encode()})
        origin.add("live/.ignore", {"file": b"branch"}, "topic/v1")
        origin.add("live/.github", {"README": TEXT})
        for repo in ["denied/.ignore", "paused/.rgignore", "paused/.gitignore"]:
            origin.add(repo, {"file": repo.encode()})
        with mount(binary, point, env):
            for name in names:
                assert not (point / "missing" / name).exists()
                assert (point / "live" / name).is_dir()
            assert len(origin.calls) == 6 and all(m == "POST" for m, _, _ in origin.calls), origin.calls
            assert sorted(os.listdir(point / "live")) == sorted(names)
            assert (point / "live/.github").is_dir()
            assert origin.rest() == ["/repos/live/.github/git/trees/HEAD"]
            for name in names:
                assert (point / "live" / name / ".ignore").read_bytes() == name.encode()
            assert (point / "by-ref/live/.ignore/topic%2Fv1/file").read_bytes() == b"branch"

            if sys.platform.startswith("linux"):
                # Repeat ripgrep's virtual-root probes and owner probes.
                # Delay the second reply until the third query. A denied
                # Git endpoint must use the usual REST fallback once.
                origin.add("search/project", {"file": TEXT})
                origin.add("search/.gitignore", {"file": TEXT})
                search = point / "search"
                assert (search / "project").is_dir()
                origin.calls.clear()
                for name in (".rgignore", ".ignore", ".gitignore"):
                    assert not (point / name).exists()
                assert not (search / ".rgignore").exists()
                assert not (search / ".ignore").exists()
                assert (search / ".gitignore").is_dir()
                assert origin.overlap and len(origin.calls) == 4, origin.calls
                assert origin.rest() == ["/repos/search/.gitignore/git/trees/HEAD"]
                assert (search / ".gitignore/file").read_bytes() == TEXT

            # A Git denial or cooldown still allows normal Trees discovery.
            # The second paused lookup must not issue another Git request.
            origin.calls.clear()
            for repo in ["denied/.ignore", "paused/.rgignore", "paused/.gitignore"]:
                assert (point / repo / "file").read_bytes() == repo.encode()
            assert [p for m, p, _ in origin.calls if m == "POST"] == [
                "/denied/.ignore.git/git-upload-pack", "/paused/.rgignore.git/git-upload-pack"
            ], origin.calls
            assert len(origin.rest()) == 3, origin.calls
        assert client.check_db()["retry_at"]["git"] > int(time.time())
        origin.calls.clear()
        with mount(binary, point, env, "--offline"):
            for name in names:
                assert (point / "live" / name / ".ignore").read_bytes() == name.encode()
            assert not origin.calls
    print("Ripgrep parent probes spared REST and preserved dotted repositories and Git cooldowns.")


def search_expiry(binary, root):
    """Age actual misses between remounts without sleeping for five minutes."""
    point = root / "expiry-mnt"
    point.mkdir()
    names = ("owner/.rgignore", "owner/.ignore", "owner/.gitignore")
    with BudgetOrigin() as origin:
        client = Client(binary, root / "expiry-cache", origin)
        env = dict(client.env, PATH=os.environ["PATH"])

        def age(seconds):
            with sqlite3.connect(client.cache / "v4/cache.db") as db:
                for name in names:
                    row, data = db.execute(
                        "SELECT id, data FROM payload WHERE id=(SELECT id FROM catalog WHERE key=?)",
                        (f"ref/{name}/HEAD".encode(),),
                    ).fetchone()
                    value = json.loads(data)
                    assert not value["sha"]
                    # The catalog also records the payload length.
                    old = str(value["at"]).encode()
                    new = str(int(time.time()) - seconds).encode()
                    assert len(old) == len(new)
                    db.execute("UPDATE payload SET data=? WHERE id=?", (data.replace(old, new, 1), row))

        def miss(expected, **options):
            origin.calls.clear()
            with mount(binary, point, dict(env, **options)):
                for name in names:
                    assert not (point / name).exists()
            assert len(origin.calls) == expected and not origin.rest(), origin.calls

        miss(3)
        age(30)
        miss(0)
        miss(3, GHFS_HEAD_TTL="20")
        age(301)
        miss(3, GHFS_HEAD_TTL="7200")
        age(30)
        for name in names:
            origin.add(name, {"file": TEXT})
        miss(0)
        # A direct lookup uses the ordinary negative TTL. An explicit
        # refresh bypasses even a brand-new negative pointer.
        assert client.run("cat", names[0] + "/file") == TEXT
        client.run("refresh", names[1])
        with mount(binary, point, env):
            for name in names[:2]:
                assert (point / name / "file").read_bytes() == TEXT
            assert not (point / names[2]).exists()
    print("Repeated parent misses respected the configured TTL, five-minute cap and explicit refresh.")


def subtree_walk(binary, root):
    """Group enumerations and search probes only below a recently listed parent."""
    class WalkOrigin(BudgetOrigin):
        def subtree_objects(self, repo, roots):
            objects = list(super().subtree_objects(repo, roots))
            if self.mode == "missing":
                objects.pop()
            elif self.mode == "extra":
                objects.append((2, b""))
            elif self.mode == "blob":
                objects.append((3, b"unexpected content"))
            return objects

        def respond(self, method, path, headers, body):
            if packet("filter blob:none") in body:
                if self.mode == "reject":
                    return 400, b"", {}
                if self.mode == "pause":
                    return 429, b"", {"Retry-After": "120"}
                if self.mode == "wire":
                    return 200, bytes((4 << 20) + 1), {}
            return super().respond(method, path, headers, body)

    point = root / "walk-mnt"
    point.mkdir()
    names = [f"p{i}" for i in range(8)]
    files = {f"{name}/src/code": name.encode() for name in names}
    files.update({f"{name}/doc/intro": TEXT for name in names})  # Shared tree ID.
    markers = (".git", ".rgignore", ".ignore", ".gitignore")
    grouped = ("good", "reserve", *markers)
    if shutil.which("rg"):
        grouped += ("rg",)
    for mode in ("single", "unlisted", *grouped, "reject", "missing", "extra", "blob", "wire", "pause"):
        with WalkOrigin() as origin:
            origin.mode = mode
            origin.server.RequestHandlerClass.disable_nagle_algorithm = True
            head = origin.add(REPO, files)
            repo = point / REPO
            if mode == ".gitignore":
                origin.add(REPO, files, "topic/v1")
                repo = point / "by-ref" / REPO / "topic%2Fv1"
            ids = [row["sha"] for row in origin.trees[REPO, head]]
            client = Client(binary, root / f"walk-{mode}", origin)
            env = dict(client.env, PATH=os.environ["PATH"])
            if mode == "reserve":
                origin.remaining = 5
                origin.reset = int(time.time()) + 3600
            else:
                env["GHFS_NO_REST"] = "1"
            with mount(binary, point, env):
                if mode == "unlisted":
                    assert not (repo / names[0] / ".git").exists()
                    assert len(origin.tree_wants) == 2 and not origin.tree_groups and not origin.batches
                    continue
                assert sorted(os.listdir(repo)) == names
                assert len(origin.tree_wants) == int(mode != "reserve")
                assert len(origin.rest()) == int(mode == "reserve")
                assert not origin.batches and not origin.tree_groups
                origin.calls.clear()
                origin.tree_wants.clear()
                if mode == "single":
                    for i, operation in enumerate(("stat", "read")):
                        file = repo / names[i] / "src/code"
                        if operation == "stat":
                            assert file.stat().st_size == 2
                        else:
                            assert file.read_bytes() == names[i].encode()
                        assert not origin.tree_groups and not origin.batches
                        assert len(origin.tree_wants) == 2 * (i + 1), origin.tree_wants
                        assert sum(m == "GET" for m, _, _ in origin.calls) == i
                    continue
                if mode == "pause":
                    for name in names[:2]:
                        try:
                            os.listdir(repo / name)
                        except OSError:
                            pass
                        else:
                            raise AssertionError("Git cooldown did not block the listing")
                    assert len(origin.calls) == 1 and not origin.tree_wants, origin.calls
                    assert client.info()["retry_at"]["git"] > int(time.time())
                    continue
                if mode in markers:
                    # Search tools check these names before readdir. Check
                    # the request now so a later listing cannot hide a miss.
                    assert not (repo / names[0] / mode).exists()
                    assert len(origin.tree_groups) == 1 and not origin.tree_wants, origin.calls
                if mode == "rg":
                    args = ["rg", "--no-config", "--no-ignore-parent", "--no-ignore-global", "--files", repo]
                    output = subprocess.check_output(args, env={"PATH": os.environ["PATH"]}, timeout=20)
                    assert sorted(output.splitlines()) == sorted(os.fsencode(repo / name) for name in files)
                if mode in grouped:
                    with ThreadPoolExecutor(8) as pool:
                        rows = list(pool.map(os.listdir, (repo / name for name in names)))
                    assert all(sorted(row) == ["doc", "src"] for row in rows)
                    assert len(origin.tree_groups) == 1 and sorted(origin.tree_groups[0][1]) == sorted(ids)
                    for name in names:
                        assert os.listdir(repo / name / "src") == ["code"]
                        assert os.listdir(repo / name / "doc") == ["intro"]
                    # A real rg can also probe virtual owner-level ignore
                    # names. Only the project itself needs a tree pack.
                    project = [p for _, p, _ in origin.calls if p.startswith(f"/{REPO}.git/")]
                    assert len(project) == 1 and not origin.tree_wants, origin.calls
                else:
                    # A bad group publishes no pages, falls back only to this
                    # tree, and suppresses further attempts for this repository.
                    for name in names[:2]:
                        assert sorted(os.listdir(repo / name)) == ["doc", "src"]
                    assert origin.tree_wants == [(REPO, ids[0]), (REPO, ids[1])]
                    assert len(origin.calls) == 3, (mode, origin.calls)
                # READDIRPLUS omits attributes when Git lacks a size.
                # An NFS client can report DT_UNKNOWN, so rg --files
                # may stat each entry. Only one HEAD per unique blob.
                other = [(m, p) for m, p, _ in origin.calls if m != "POST"]
                if mode == "rg" and os.uname().sysname != "Linux":
                    blobs = {f"/{REPO}/{head}/{name}": data for name, data in files.items()}
                    assert all(m == "HEAD" and p in blobs for m, p in other), other
                    assert len(other) == len({blobs[p] for _, p in other}), other
                else:
                    assert not other, other
                assert not origin.batches
            origin.calls.clear()
            if mode in grouped:
                with mount(binary, point, env, "--offline"):
                    assert os.listdir(repo / names[-1] / "src") == ["code"]
                assert not origin.calls
            else:
                # A new process shares the fallback decision.
                with mount(binary, point, env):
                    assert sorted(os.listdir(repo)) == names
                    assert sorted(os.listdir(repo / names[2])) == ["doc", "src"]
                assert len(origin.calls) == 1 and origin.tree_wants[-1] == (REPO, ids[2])
    print("Git subtree walks shared metadata, rejected bad packs, honored cooldowns and kept single reads lazy.")


def mounted(binary, root, origin):
    head = fixture(origin)
    point = root / "mnt"
    point.mkdir()
    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "mount-cache"), GHFS_NO_REST="1", PATH=os.environ["PATH"])
    repo = point / REPO
    with mount(binary, point, env):
        assert set(os.listdir(repo)) == {p.split("/")[0] for p in FILES}
        assert set(os.listdir(repo / "src")) == {"large", "new", "private"}
        assert all(m == "POST" for m, _, _ in origin.calls) and not origin.batches, origin.calls
        assert (repo / "README").stat().st_size == len(TEXT)
        assert (repo / "README").read_bytes() == TEXT
        assert (repo / "duplicate").stat().st_size == len(TEXT)
        assert os.readlink(repo / "alias") == "README"
        assert (repo / "alias").read_bytes() == TEXT
        assert (repo / "empty").stat().st_size == 0
        assert (repo / "run").stat().st_mode & 0o100
        assert (repo / LONG).read_bytes() == FILES[LONG]
        with (repo / "src/large").open("rb", buffering=0) as file:
            file.seek(1 << 20)
            assert file.read() == b"tail"
        assert (point / "by-ref" / REPO / "br%2F100%25/README").read_bytes() == b"on branch"
        assert (point / "by-ref" / REPO / head / "README").read_bytes() == TEXT
        assert not origin.rest(), origin.calls
    origin.calls.clear()
    with mount(binary, point, env, "--offline"):
        assert (repo / "README").read_bytes() == (repo / "alias").read_bytes() == TEXT
        assert (repo / LONG).read_bytes() == FILES[LONG]
        assert not origin.calls
    print("Real mount with zero REST requests passed, including long paths, refs and offline remount.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--mount", action="store_true")
    args = parser.parse_args()
    with BudgetOrigin() as server, tempfile.TemporaryDirectory(prefix="ghfs-reserve-", dir="/tmp") as temp:
        if args.mount:
            mounted(args.binary.resolve(), Path(temp).resolve(), server)
            subtree_walk(args.binary.resolve(), Path(temp).resolve())
            search_parents(args.binary.resolve(), Path(temp).resolve())
            search_expiry(args.binary.resolve(), Path(temp).resolve())
            if os.uname().sysname == "Linux":
                mixed_burst(args.binary.resolve(), Path(temp).resolve())
        else:
            direct(args.binary.resolve(), Path(temp), server)
            initial_block(args.binary.resolve(), Path(temp), server)
            reserve(args.binary.resolve(), Path(temp), server)
            reserve(args.binary.resolve(), Path(temp), server, 60, 6)
            reserve(args.binary.resolve(), Path(temp), server, 5000, 500)
            reserve(args.binary.resolve(), Path(temp), server, "malformed")
            burst(args.binary.resolve(), Path(temp), server)
