"""Run the Blood CLI against a loopback GitHub, with no git, gh or network dependency."""

import argparse
import gzip
import json
import sqlite3
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from email.utils import formatdate
from pathlib import Path
from urllib.parse import quote

from origin import Origin, object_id, object_pack, packet

BLOCK = 1 << 20
LARGE = bytes(range(256)) * (BLOCK // 256) + b"\x00end"
NAME = "src/name #λ?%"
REPO = "owner/repo"


class TestOrigin(Origin):
    behavior = ""
    tree_reply = None

    def respond(self, method, path, headers, body):
        numeric = path.startswith("/repositories/42/git/")
        if numeric:
            if self.behavior == "moved-again":
                location = "https://api.github.com" + path.replace("/42/", "/43/")
                return 301, b"", {"Location": location}
            path = path.replace("/repositories/42/", f"/repos/{REPO}/", 1)
        code, data, fields = super().respond(method, path, headers, body)
        tree = "/git/trees/" in path
        raw = method == "GET" and not path.startswith("/repos/")
        behavior = self.behavior
        if method == "POST" and packet("filter tree:0") in body:
            if behavior == "wrong-commit":
                return 200, object_pack([(1, b"tree " + b"0" * 40 + b"\n\nother\n")]), fields
            if behavior == "long-pin":
                return 200, b" " * (2 * BLOCK + 1), fields
            if behavior == "bad-pack":
                return 200, data[:-5] + bytes([data[-5] ^ 1]) + data[-4:], fields
            if behavior == "git-error":
                return 200, packet("ERR private body"), fields
            if behavior == "unavailable":
                return 503, b"private body", {}
        if method == "POST" and body.startswith(packet("command=fetch")):
            if behavior == "reject-wants":
                return 200, packet("ERR upload-pack: not our ref " + self.batches[-1][1][0]), fields
            if behavior == "wrong-object":
                # Valid zlib, pack checksum and object length. Wrong Git ID.
                return 200, object_pack([(3, b"WRONG!")]), fields
        if tree:
            if self.tree_reply and not numeric:
                return self.tree_reply
            if behavior == "redirect":
                return 302, b"", {"Location": "/never-follow"}
            if behavior == "oversize":
                return 200, gzip.compress(b" " * (16 << 20) + data), {"Content-Encoding": "gzip"}
            if behavior == "denied":
                return 403, b"private body", {"X-RateLimit-Remaining": "10", "X-RateLimit-Reset": self.reset}
            if behavior == "last":
                fields.update({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": self.reset})
            if behavior == "throttled":
                return 403, b"private body", {"Retry-After": "120"}
            if behavior == "secondary":
                return 403, b"secondary rate limit" + b" private body" * 10000, {"X-RateLimit-Remaining": "4"}
            if behavior == "abuse":
                return 403, b"\xff private body: Abuse DETECTION", {"X-RateLimit-Remaining": "4"}
            if behavior == "reset":
                return 429, b"", {"Retry-After": "1", "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": self.reset}
        if (method == "HEAD" or raw) and behavior == "hide-size":
            return 404, b"", {}
        if raw and behavior == "unavailable":
            return 503, b"private body", {}
        if raw and behavior in ("fallback", "reject-wants"):
            return 404, b"", {}
        if raw and behavior == "hidden":
            return 403, b"private body", {"X-RateLimit-Remaining": "10"}
        if (raw and behavior == "raw") or (method == "POST" and behavior == "git"):
            return 429, b"private body", {"Retry-After": "120"}
        if (raw and behavior == "last-raw") or (method == "POST" and behavior == "last-git"):
            fields.update({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": self.reset})
        if raw or "/git/blobs/" in path:
            if behavior in ("corrupt", "wrong-object"):
                data = b"!" + data[1:]
            if behavior == "short":
                data = data[:-1]
            if behavior == "wrong-range":
                fields["Content-Range"] = "bytes 0-3/4"
            if behavior == "ignored-range":
                return 200, LARGE, {}
        return code, data, fields


def check_pins(run, origin, commit, tree):
    # One depth-one Git fetch resolves annotated tags without spending REST.
    git = ("POST", f"/{REPO}.git/git-upload-pack", None)
    chain = [commit]
    for _ in range(5):
        chain.append(origin.add_tag(REPO, chain[-1]))
    origin.calls.clear()
    pinned = json.loads(run("stat", REPO, "--ref", chain[4], "--json"))
    assert pinned["commit"] == commit
    assert run("cat", f"{REPO}/README", "--ref", chain[4], "--offline") == b"hello\n"
    assert origin.calls == [git]

    # Known non-commit types and definite misses are briefly negative-cached.
    blob = object_id("blob", LARGE)
    for oid in (chain[5], tree, blob, origin.add_tag(REPO, tree), origin.add_tag(REPO, blob), "0" * 40):
        origin.calls.clear()
        for _ in range(2):
            run("stat", REPO, "--ref", oid, fails=True)
        assert origin.calls == [git], origin.calls

    # Transport errors and unverifiable packs must be retryable immediately.
    for behavior in ("wrong-commit", "long-pin", "bad-pack", "git-error", "unavailable"):
        origin.calls.clear()
        origin.behavior = behavior
        run("stat", REPO, "--ref", commit, group=behavior, fails=True)
        origin.behavior = ""
        assert json.loads(run("stat", REPO, "--ref", commit, "--json", group=behavior))["commit"] == commit
        assert origin.calls == [git, git], origin.calls


def check_blob_requests(run, origin):
    repo = "owner/restricted"
    exact = LARGE[:BLOCK]
    sha = origin.add(repo, {"link": ("120000", b"README"), "exact": exact, "large": LARGE})
    git = ("POST", f"/{repo}.git/git-upload-pack", None)

    def raw(name, span=None):
        return ("GET", f"/{repo}/{sha}/{name}", span)

    def rest(data, span=None):
        return ("GET", f"/repos/{repo}/git/blobs/{object_id('blob', data)}", span)

    # One whole block is eligible for Git, but a short tail of a larger file
    # must retain the original byte range all the way to the API fallback.
    run("ls", repo, group="hidden")
    origin.behavior = "hidden"
    origin.calls.clear()
    assert run("cat", f"{repo}/exact", "--length", 8, group="hidden") == exact[:8]
    assert run("cat", f"{repo}/exact", "--offline", group="hidden") == exact
    assert origin.calls == [raw("exact"), git], origin.calls
    assert origin.batches[-1] == (repo, [object_id("blob", exact)])
    span = f"bytes={BLOCK}-{BLOCK + 3}"
    origin.calls.clear()
    assert run("cat", f"{repo}/large", "--offset", BLOCK, group="hidden") == LARGE[-4:]
    assert origin.calls == [raw("large", span), rest(LARGE, span)], origin.calls

    # One rejected Git want disables further probes across processes for the
    # repository. The authenticated REST object endpoint remains available.
    origin.behavior = "reject-wants"
    run("ls", repo, group="reject")
    origin.calls.clear()
    assert run("cat", f"{repo}/link", group="reject") == b"README"
    assert run("cat", f"{repo}/exact", group="reject") == exact
    assert origin.calls == [git, rest(b"README"), raw("exact"), rest(exact)], origin.calls

    # Neither a valid pack containing another object nor a corrupt REST
    # fallback may populate the cache. Retry only the supported endpoint.
    origin.behavior = "wrong-object"
    run("ls", repo, group="wrong-object")
    origin.calls.clear()
    run("cat", f"{repo}/link", group="wrong-object", fails=True)
    run("cat", f"{repo}/link", "--offline", group="wrong-object", fails=True)
    assert origin.calls == [git, rest(b"README")], origin.calls
    origin.behavior = ""
    origin.calls.clear()
    assert run("cat", f"{repo}/link", group="wrong-object") == b"README"
    assert origin.calls == [rest(b"README")], origin.calls
    print("Private paths, exact 1 MiB Git wants, ranged REST fallback and rejected or malformed packs passed.")


def check_budget(run, origin):
    def info(group):
        return json.loads(run("cache", "--json", group=group))

    # A decompressed body over 16 MiB is rejected before parsing. GitHub
    # already counted the request, so the shallow fallback must use Git.
    huge = gzip.compress(b" " * (16 * BLOCK + 1), compresslevel=1)
    reset = {"X-RateLimit-Reset": origin.reset}
    for remaining in ("0", "5"):
        group = "oversized-" + remaining
        origin.tree_reply = (200, huge, {
            **reset, "X-RateLimit-Remaining": remaining, "Content-Encoding": "gzip",
        })
        origin.calls.clear()
        assert run("ls", f"{REPO}/src", group=group).decode().strip() == NAME.split("/")[1]
        assert [p for m, p, _ in origin.calls if m == "GET"] == [f"/repos/{REPO}/git/trees/HEAD?recursive=1"]
        state = info(group)
        assert state["rest_reserve_until"] == int(origin.reset)
        assert state["retry_at"] == ({"rest": int(origin.reset)} if remaining == "0" else {})

    origin.tree_reply = (404, b"", {**reset, "X-RateLimit-Remaining": "4"})
    origin.calls.clear()
    run("ls", "owner/absent", group="missing", fails=True)
    assert info("missing")["rest_reserve_until"] == int(origin.reset)
    assert b"README" in run("ls", REPO, group="missing")
    assert sum(m == "GET" for m, _, _ in origin.calls) == 1

    # A reset header alone establishes neither primary exhaustion nor a
    # secondary limit. Retry-After may carry a duration or an HTTP date.
    origin.tree_reply = (403, b"forbidden", reset)
    origin.calls.clear()
    for _ in range(2):
        assert b"denied" in run("ls", REPO, group="forbidden", fails=True)
    assert len(origin.calls) == 2 and not info("forbidden")["retry_at"]
    deadline = int(time.time()) + 180
    for group, status, extra, wait in (
        ("no-remaining", 403, {}, 60),
        ("secondary-budget", 403, {"X-RateLimit-Remaining": "3"}, 60),
        ("seconds", 429, {"Retry-After": "95"}, 95),
        ("http-date", 403, {"Retry-After": formatdate(deadline, usegmt=True)}, None),
        ("service-pause", 503, {"Retry-After": "120"}, 120),
    ):
        origin.tree_reply = (status, b"Secondary rate limit", {**reset, **extra})
        origin.calls.clear()
        start = int(time.time())
        for _ in range(2):
            assert b"rate limit" in run("ls", REPO, group=group, fails=True)
        assert len(origin.calls) == 1
        state = info(group)
        assert not state["rest_reserve_until"]
        until = state["retry_at"]["rest"]
        if wait is None:
            assert until == deadline
        else:
            assert start + wait <= until <= int(time.time()) + wait
    origin.tree_reply = None
    # The last successful response is usable. The shared pause applies to
    # the exhausted endpoint alone, even across independent CLI invocations.
    for endpoint in ("raw", "git"):
        group = "last-" + endpoint
        origin.behavior = group
        run("ls", REPO, group=group)
        origin.calls.clear()
        if endpoint == "raw":
            assert run("cat", f"{REPO}/README", group=group) == b"hello\n"
            assert b"rate limit" in run("cat", f"{REPO}/run", group=group, fails=True)
            run("ls", f"by-ref/{REPO}", group=group)
        else:
            run("ls", f"by-ref/{REPO}", group=group)
            assert b"rate limit" in run("refresh", REPO, group=group, fails=True)
            assert run("cat", f"{REPO}/README", group=group) == b"hello\n"
        assert sorted(m for m, _, _ in origin.calls) == ["GET", "POST"]
        state = info(group)
        assert state["retry_at"] == {endpoint: int(origin.reset)} and not state["rest_reserve_until"]
    origin.behavior = ""
    print("REST budget survived oversized transfers and 404s. Secondary limits used their own retry times.")


def check_moves(run, origin, sha):
    # A move can change only the repository prefix. A configured origin
    # receives the numeric request itself, without any token or URL hop.
    named = f"/repos/{REPO}/git/trees/HEAD"
    api = "https://api.github.com"
    numeric = "/repositories/42/git/trees/"
    location = api + numeric + "HEAD"
    origin.calls.clear()
    origin.tree_reply = (301, b"", {"Location": location})
    assert b"README" in run("ls", REPO, group="moved")
    assert run("ls", f"{REPO}/src", group="moved").strip().decode() == NAME.split("/")[1]
    assert [p for _, p, _ in origin.calls] == [named, numeric + "HEAD", numeric + sha + "?recursive=1"]
    origin.calls.clear()
    origin.behavior = "fallback"
    assert run("cat", f"{REPO}/large", "--offset", BLOCK, group="moved") == LARGE[BLOCK:]
    assert origin.calls[-1] == ("GET", "/repositories/42/git/blobs/" + object_id("blob", LARGE),
                                f"bytes={BLOCK}-{BLOCK + 3}")
    origin.behavior = ""
    origin.calls.clear()
    origin.tree_reply = (308, b"", {"Location": location + "?recursive=1"})
    assert run("cat", f"{REPO}/{NAME}", group="recursive-move") == b"\x00\xff"
    assert [p for _, p, _ in origin.calls[:2]] == [named + "?recursive=1", numeric + "HEAD?recursive=1"]

    # The first 301 already spent one point. No second REST call is
    # allowed once that response reaches the shared reserve.
    origin.calls.clear()
    origin.tree_reply = (301, b"", {"Location": location, "X-RateLimit-Remaining": "5",
                                    "X-RateLimit-Reset": origin.reset})
    assert b"README" in run("ls", REPO, group="low-move")
    assert [p for m, p, _ in origin.calls if m == "GET"] == [named]
    assert json.loads(run("cache", "--json", group="low-move"))["rest_reserve_until"] == int(origin.reset)

    origin.behavior = "moved-again"
    origin.tree_reply = (301, b"", {"Location": location})
    origin.calls.clear()
    assert b"redirected" in run("ls", REPO, group="twice", fails=True)
    assert [p for _, p, _ in origin.calls] == [named, numeric + "HEAD"]
    origin.behavior = ""
    for status, headers in (
        (302, {"Location": location}),
        (307, {"Location": location}),
        (301, {"Location": location, "location": location}),
        (301, {"Location": location.replace("https://", "http://")}),
        (301, {"Location": location.replace(api, api + ".invalid")}),
        (301, {"Location": location.replace("42", "0")}),
        (301, {"Location": location.replace("42", "9" * 24)}),
        (301, {"Location": location.replace("HEAD", "other")}),
        (301, {"Location": location + "?recursive=1"}),
    ):
        origin.tree_reply = (status, b"", headers)
        origin.calls.clear()
        assert b"redirected" in run("ls", REPO, group="bad-move", fails=True)
        assert origin.calls == [("GET", named, None)], origin.calls
    origin.tree_reply = None
    print("Repository moves reused one numeric ID, preserved ranges and respected the REST reserve.")


def check_backoff(run, origin, cache):
    group = "repeated-secondary"
    db_path = cache / group / "v4/cache.db"

    def expire():
        # Simulate a user retrying just after the deadline across processes.
        with sqlite3.connect(db_path) as db:
            db.execute("UPDATE policy SET rest_until=?", (int(time.time()) - 1,))

    def throttle(delay):
        origin.calls.clear()
        start = int(time.time())
        for _ in range(2):
            assert b"rate limit" in run("ls", REPO, group=group, fails=True)
        assert len(origin.calls) == 1
        state = json.loads(run("cache", "--json", group=group))
        assert start + delay <= state["retry_at"]["rest"] <= int(time.time()) + delay, state

    origin.tree_reply = (403, b"secondary rate limit", {})
    throttle(60)
    run("cache", "prune", group=group)
    run("cache", "limit", "64k", group=group)
    expire()
    origin.tree_reply = (429, b"", {"Retry-After": "30"})
    throttle(120)
    expire()
    origin.tree_reply = (429, b"", {})
    throttle(240)
    expire()
    origin.tree_reply = None
    assert b"README" in run("ls", REPO, group=group)
    run("cache", "prune", group=group)
    origin.tree_reply = (429, b"", {})
    throttle(60)
    origin.tree_reply = None
    print("Secondary pauses grew from 60 to 120 to 240 seconds across processes, then reset after success.")


def check_hidden_lengths(run, origin, cache):
    group = "hidden-size"

    def git_only(*args, **kwargs):
        return run(*args, **kwargs, group=group, no_rest=True)

    git_only("ls", REPO)
    origin.behavior = "hide-size"
    origin.calls.clear()
    # The large blob exceeds the Git-only probe's size ceiling. Every
    # concurrent caller must fail, but only one may fetch the rejected pack.
    with ThreadPoolExecutor(8) as pool:
        errors = list(pool.map(lambda _: git_only("stat", f"{REPO}/large", fails=True), range(8)))
    assert all(errors)
    git_only("stat", f"{REPO}/large", "--offline", fails=True)
    assert [m for m, _, _ in origin.calls] == ["HEAD", "POST"], origin.calls
    origin.calls.clear()
    assert git_only("cat", f"{REPO}/README") == b"hello\n"
    assert git_only("cat", f"{REPO}/README", "--offline") == b"hello\n"
    assert [m for m, _, _ in origin.calls] == ["GET", "POST"]
    # Advance the scratch cache's timestamp so the test needs no sleep.
    key = f"length-failed/{REPO}/{object_id('blob', LARGE)}".encode()
    with sqlite3.connect(cache / group / "v4/cache.db") as db:
        old = str(int(time.time()) - 10).encode()
        changed = db.execute("UPDATE payload SET data=? WHERE id=(SELECT id FROM catalog WHERE key=?)", (old, key))
        assert changed.rowcount == 1
    origin.behavior = ""
    origin.calls.clear()
    assert json.loads(git_only("stat", f"{REPO}/large", "--json"))["size"] == len(LARGE)
    assert [m for m, _, _ in origin.calls] == ["HEAD"]
    print("Eight hidden file lookups shared one failed probe. Other files and later retries succeeded.")


def exercise(binary, cache, origin):
    def run(*args, fails=False, group="main", no_rest=False):
        # A real subprocess every time tests persistence and keeps command invocations independent.
        env = dict(
            origin.env, PATH="", GH_TOKEN="fixture", GITHUB_TOKEN="fixture", GHFS_CACHE_DIR=str(cache / group)
        )
        if no_rest:
            env["GHFS_NO_REST"] = "1"
        p = subprocess.run([binary, *map(str, args)], check=False, env=env, capture_output=True, timeout=15)
        assert p.returncode == int(fails), (args, p.returncode, p.stderr, p.stdout[:64])
        assert b"private body" not in p.stderr
        if fails:
            assert not p.stdout and p.stderr, (args, p.stderr, p.stdout[:64])
            return p.stderr
        return p.stdout

    origin.reset = str(int(time.time()) + 3600)
    origin.batch = True
    files = {
        "README": b"hello\n",
        "run": ("100755", b"run"),
        "link": ("120000", b"README"),
        "module": ("160000", b"nested"),
        "large": LARGE,
        "same": LARGE,
        NAME: b"\x00\xff",
    }
    sha = origin.add(REPO, files)
    topic = origin.add(REPO, {"README": b"topic"}, ref="topic/x")
    origin.add(REPO, {"README": b"tag"}, ref="refs/tags/v1")
    run("cat", f"{REPO}/README", "--offline", fails=True)
    assert not origin.calls
    rows = json.loads(run("ls", "/OwNeR/REPO/", "--json"))
    assert {row["name"]: row["mode"] for row in rows} == {
        "src": 0o40500,
        "module": 0o100400,
        "link": 0o120777,
        "run": 0o100500,
        "README": 0o100400,
        "large": 0o100400,
        "same": 0o100400,
    }
    node = json.loads(run("stat", f"{REPO}/{NAME}", "--json"))
    assert (node["commit"], node["path"], node["size"]) == (sha, NAME, 2)
    assert run("cat", f"{REPO}/module") == b""
    assert all("/git/trees/" in path or method == "POST" for method, path, _ in origin.calls)
    origin.calls.clear()
    assert run("cat", f"{REPO}/{NAME}") == files[NAME]
    assert origin.calls == [("GET", f"/{REPO}/{sha}/{quote(NAME)}", None)]
    git = ("POST", f"/{REPO}.git/git-upload-pack", None)
    origin.calls.clear()
    assert run("cat", f"{REPO}/link") == b"README"
    assert run("cat", f"{REPO}/link", "--offline") == b"README"
    assert origin.calls == [git] and origin.batches == [(REPO, [object_id("blob", b"README")])]

    origin.calls.clear()
    big = f"{REPO}/large"
    assert run("cat", big, "--offset", len(LARGE)) == b""
    assert run("cat", big, "--offset", BLOCK, "--length", 4) == LARGE[-4:]
    assert run("cat", big, "--offset", BLOCK - 2, "--length", 4) == LARGE[BLOCK - 2 : BLOCK + 2]
    assert run("cat", f"{REPO}/same", "--offline") == LARGE
    assert [r for _, _, r in origin.calls] == [f"bytes={BLOCK}-{BLOCK + 3}", f"bytes=0-{BLOCK - 1}"]

    assert run("ls", f"by-ref/{REPO}").splitlines() == [b"topic%2Fx", b"v1"]
    assert run("cat", f"{REPO}/README", "--ref", "topic/x") == b"topic"
    assert run("cat", f"/by-ref/{REPO}/topic%2Fx/README", "--offline") == b"topic"
    assert run("cat", f"{REPO}/README", "--ref", topic.upper(), "--offline") == b"topic"
    assert run("cat", f"{REPO}/README", "--ref", "v1") == b"tag"
    origin.behavior = "fallback"
    origin.calls.clear()
    assert run("cat", f"{REPO}/README") == b"hello\n"
    assert origin.calls == [("GET", f"/{REPO}/{sha}/README", None), git], origin.calls
    assert origin.batches[-1] == (REPO, [object_id("blob", b"hello\n")])
    origin.behavior = ""
    check_blob_requests(run, origin)
    check_pins(run, origin, sha, next(row["oid"] for row in rows if row["name"] == "src"))
    origin.truncate = True
    assert run("cat", f"{REPO}/{NAME}", group="truncated") == files[NAME]
    origin.truncate = False

    # Failed transfers must never publish a partial file, even if the HTTP status is 2xx.
    run("ls", REPO, group="failure")
    for behavior in ("wrong-range", "short", "ignored-range"):
        origin.behavior = behavior
        run("cat", big, "--offset", BLOCK, group="failure", fails=True)
    origin.behavior = "corrupt"
    run("cat", f"{REPO}/README", group="failure", fails=True)
    origin.behavior = ""
    assert run("cat", f"{REPO}/README", group="failure") == b"hello\n"
    assert run("cat", big, "--offset", BLOCK, group="failure") == LARGE[-4:]
    for behavior in ("redirect", "denied"):
        origin.behavior = behavior
        error = run("ls", REPO, group="bad-tree", fails=True)
        if behavior == "redirect":
            assert b"current owner" in error
    assert all(path != "/never-follow" for _, path, _ in origin.calls)
    # A single wide directory can fit in Git's compact tree even when
    # the same JSON representation exceeds the transport's maximum.
    origin.behavior = "oversize"
    origin.calls.clear()
    assert b"README" in run("ls", REPO, group="wide")
    assert [m for m, _, _ in origin.calls] == ["GET", "POST", "POST", "POST"], origin.calls
    assert run("cat", f"{REPO}/README", group="wide") == b"hello\n"
    assert sum("/git/trees/" in path for _, path, _ in origin.calls) == 1
    assert run("cat", f"{REPO}/README", "--offline", group="wide") == b"hello\n"
    origin.behavior = ""
    run("ls", REPO, group="bad-tree")
    # A last successful call can exhaust REST. The next process may still read
    # cached metadata, read a link over Git, use the raw CDN or list Git refs.
    origin.behavior = "last"
    run("ls", REPO, group="last")
    origin.behavior = ""
    origin.calls.clear()
    assert run("cat", f"{REPO}/link", group="last") == b"README"
    assert json.loads(run("stat", REPO, "--ref", topic, "--json", group="last"))["commit"] == topic
    assert run("cat", f"{REPO}/README", group="last") == b"hello\n"
    run("ls", f"by-ref/{REPO}", group="last")
    assert [method for method, _, _ in origin.calls] == ["POST", "POST", "GET", "POST"]
    origin.behavior = "fallback"
    origin.calls.clear()
    assert run("cat", f"{REPO}/run", group="last") == b"run"
    assert origin.calls == [("GET", f"/{REPO}/{sha}/run", None), git], origin.calls
    origin.calls.clear()
    err = run("cat", big, "--offset", BLOCK, group="last", fails=True)
    assert origin.reset.encode() in err and b"rate limit" in err
    assert origin.calls == [("GET", f"/{REPO}/{sha}/large", f"bytes={BLOCK}-{BLOCK + 3}")]
    for behavior in ("secondary", "abuse", "reset"):
        origin.behavior = behavior
        origin.calls.clear()
        for _ in range(2):
            err = run("ls", REPO, group=behavior, fails=True)
            assert b"rate limit" in err, err
            if behavior == "reset":
                assert origin.reset.encode() in err
        assert len(origin.calls) == 1, origin.calls
    origin.behavior = "unavailable"
    origin.calls.clear()
    run("cat", f"{REPO}/run", fails=True)
    assert len(origin.calls) == 1 and "/git/blobs/" not in origin.calls[0][1], origin.calls
    origin.behavior = ""
    for endpoint, args in (("raw", ["cat", f"{REPO}/run"]), ("git", ["ls", f"by-ref/{REPO}"])):
        run("ls", REPO, group=endpoint)
        origin.behavior = endpoint
        origin.calls.clear()
        for _ in range(2):
            err = run(*args, group=endpoint, fails=True)
            assert b"rate limit" in err and b"Retry in" in err
        assert len(origin.calls) == 1, origin.calls
        origin.behavior = ""
        origin.calls.clear()
        assert run("cat", f"{REPO}/link", group=endpoint) == b"README"
        rest = ("GET", f"/repos/{REPO}/git/blobs/" + object_id("blob", b"README"), None)
        assert origin.calls == [rest if endpoint == "git" else git], origin.calls

    # Four different repositories miss at once. One 403 must stop all waiting
    # REST requests, across processes, before a second request hits the wire.
    repos = [f"owner/repo{i}" for i in range(4)]
    for repo in repos:
        origin.add(repo, files)
    origin.calls.clear()
    origin.behavior = "throttled"
    origin.delay = 0.05
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda repo: run("ls", repo, group="throttle", fails=True), repos))
    assert all(b"rate limit" in result for result in results), results
    assert len([p for _, p, _ in origin.calls if "/git/trees/" in p]) == 1, origin.calls
    origin.delay = 0
    origin.behavior = ""
    check_budget(run, origin)
    check_moves(run, origin, sha)
    check_backoff(run, origin, cache)
    check_hidden_lengths(run, origin, cache)
    assert not origin.auth_received, "credentials were sent to a custom origin"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    with TestOrigin() as origin, tempfile.TemporaryDirectory() as cache:
        exercise(parser.parse_args().binary.resolve(), Path(cache), origin)
    print("Remote CLI tests passed (lazy reads, refs, transfer checks, per-endpoint cooldowns).")
