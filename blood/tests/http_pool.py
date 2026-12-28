"""Exercise concurrent HTTP requests, persistent cooldowns and cancellation on Linux FUSE."""

import argparse
import errno
import os
import random
import subprocess
import tempfile
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from mount import mount
from origin import Origin
from system import Client

REPO = "org/data"
LIMIT = {"raw": 4, "git": 2, "rest": 1}


def read_byte(path):
    # Python's buffered reads can return None on EAGAIN. Observe the syscall.
    with path.open("rb", buffering=0) as source:
        return os.read(source.fileno(), 1)


class Metered(Origin):
    """Pause one endpoint at a time, counting TCP connections and HTTP requests."""

    def __init__(self):
        super().__init__()
        self.requests = Counter()
        self.clients = defaultdict(set)
        self.condition = threading.Condition()
        self.limit = set()
        self.hold = None
        self.release = threading.Event()
        self.head_fields = None
        self.encoded_range = False
        owner = self

        class Handler(self.server.RequestHandlerClass):
            disable_nagle_algorithm = True

            def do_GET(self):
                endpoint = "git" if self.command == "POST" else "rest" if self.path.startswith("/repos/") else "raw"
                with owner.condition:
                    owner.requests[endpoint] += 1
                    owner.clients[endpoint].add(self.client_address)
                    owner.condition.notify_all()
                if owner.hold == endpoint:
                    owner.release.wait(timeout=10)
                super().do_GET()

            do_POST = do_GET

            def do_HEAD(self):
                if owner.head_fields is None:
                    return super().do_HEAD()
                self.send_response(200)
                for key, value in owner.head_fields:
                    self.send_header(key, value)
                self.end_headers()

        self.server.RequestHandlerClass = Handler

    def respond(self, method, path, headers, body):
        if method == "POST" and "git" in self.limit:
            return 429, b"", {"Retry-After": "120"}
        if method == "GET" and not path.startswith("/repos/") and "raw" in self.limit:
            return 403, b"Secondary RATE LIMIT", {"X-RateLimit-Remaining": "9"}
        status, data, fields = super().respond(method, path, headers, body)
        if self.encoded_range and status == 206:
            fields["Content-Encoding"] = "gzip"
        return status, data, fields

    @contextmanager
    def blocked(self, pool, endpoint, operation, paths):
        self.hold = endpoint
        self.release.clear()
        start = self.requests[endpoint]
        expected = LIMIT[endpoint]
        try:
            tasks = [pool.submit(operation, path) for path in paths]
            with self.condition:
                assert self.condition.wait_for(lambda: self.requests[endpoint] >= start + expected, timeout=5)
            # Give the other filesystem workers time to queue against the full pool.
            time.sleep(0.1)
            active = self.requests[endpoint] - start
            print(f"{endpoint} had {active} in flight for {len(tasks)} callers.", flush=True)
            assert active == expected
            yield tasks
        finally:
            self.hold = None
            self.release.set()


def sizes(binary, root, origin):
    # Metadata from Git requires a raw HEAD. Failed size and range checks
    # must leave no cached result that a retry could mistake for valid data.
    origin.add("org/size", {"large": b"x" * (1 << 20) + b"tail"})
    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "sizes"), GHFS_NO_REST="1", PATH=os.environ["PATH"])
    command = [binary, "cat", "org/size/large", "--offset", str(1 << 20)]
    length = ("Content-Length", str((1 << 20) + 4))
    for fields in ([], [("Content-Length", "0")], [("Content-Length", "4x")], [length, length], [length, ("Content-Encoding", "gzip")]):
        origin.head_fields = fields
        result = subprocess.run(command, capture_output=True, env=env, timeout=5, check=False)
        assert result.returncode == 1 and not result.stdout, (fields, result)
    origin.head_fields = None
    origin.encoded_range = True
    result = subprocess.run(command, capture_output=True, env=env, timeout=5, check=False)
    assert result.returncode == 1 and not result.stdout, result
    origin.encoded_range = False
    assert subprocess.check_output(command, env=env, timeout=5) == b"tail"
    print("Invalid HEAD lengths and encoded metadata or byte ranges were rejected.")


def shared_processes(binary, root, origin):
    repos = [f"shared/repo{i}" for i in range(12)]
    for repo in repos:
        origin.add(repo, {"file": repo.encode(), "limited": b"uncached " + repo.encode()})
    client = Client(binary, root / "shared", origin)
    point = root / "shared-mount"
    point.mkdir()
    env = dict(client.env, PATH=os.environ["PATH"])

    def fetch(repo):
        # Mix independent CLI processes with two kernel callers.
        if repo in repos[:2]:
            return (point / repo / "file").read_bytes()
        return client.run("cat", repo + "/file")

    with mount(binary, point, env), ThreadPoolExecutor(len(repos)) as pool:
        with origin.blocked(pool, "rest", lambda repo: client.run("ls", repo), repos) as tasks:
            assert not any(task.done() for task in tasks)
        assert all(task.result() == b"file\nlimited\n" for task in tasks)
        with origin.blocked(pool, "git", lambda repo: client.run("ls", "by-ref/" + repo), repos) as tasks:
            assert not any(task.done() for task in tasks)
        assert all(task.result() == b"" for task in tasks)
        with origin.blocked(pool, "raw", fetch, repos) as tasks:
            assert not any(task.done() for task in tasks)
        assert [task.result() for task in tasks] == [repo.encode() for repo in repos]

        origin.limit.add("raw")
        before = origin.requests["raw"]
        with origin.blocked(pool, "raw", lambda repo: client.run("cat", repo + "/limited", code=1), repos) as tasks:
            assert not any(task.done() for task in tasks)
        assert all(b"rate limit" in task.result() for task in tasks)
        assert origin.requests["raw"] == before + LIMIT["raw"]
        origin.limit.clear()
        assert client.info()["retry_at"].keys() == {"raw"}
        assert (point / repos[1] / "file").read_bytes() == repos[1].encode()
    print("Separate processes and a mount shared endpoint limits and a queued cooldown.")


def exercise(binary, root, origin):
    sizes(binary, root, origin)
    origin.requests.clear()
    origin.clients.clear()
    point = root / "mnt"
    point.mkdir()
    repo = point / REPO
    rng = random.Random(219)
    files = {f"file{i:02}": rng.randbytes(1 << 20) for i in range(24)}
    origin.add(REPO, files)
    data = [repo / name for name in files]
    refs = []
    for i in range(24):
        name = f"org/repo{i}"
        origin.add(name, {"ok": b"ok"})
        origin.add(name, {"ok": b"ok"}, ref="topic")
        refs.append(point / "by-ref" / name)
    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "cache"), PATH=os.environ["PATH"])
    with mount(binary, point, env) as proc, ThreadPoolExecutor(16) as pool:
        assert sorted(os.listdir(repo)) == sorted(files)
        # Warm each repository's existence check before holding the Git endpoint.
        assert all(path.is_dir() for path in refs)
        # Saturate just the raw endpoint. Other workers can still use Git
        # and REST, including a cold directory with an uncached repository.
        origin.add("org/other", {"ok": b"ok"})
        with origin.blocked(pool, "raw", Path.read_bytes, data[:4]) as first:
            assert pool.submit(os.listdir, refs[0]).result(timeout=5) == ["topic"]
            assert pool.submit(os.listdir, point / "org/other").result(timeout=5) == ["ok"]
        for task, path in zip(first, data[:4]):
            assert task.result(timeout=10) == files[path.name]
        with origin.blocked(pool, "raw", Path.read_bytes, data[4:12]) as tasks:
            assert not any(task.done() for task in tasks)
        for task, path in zip(tasks, data[4:12]):
            assert task.result(timeout=10) == files[path.name]
        rss = Path(f"/proc/{proc.pid}/smaps_rollup").read_text().splitlines()
        print("After 12 unique 1 MiB reads", *(line for line in rss if line.startswith(("Rss:", "Anonymous:"))))
        with origin.blocked(pool, "git", os.listdir, refs[1:12]) as tasks:
            assert not any(task.done() for task in tasks)
        assert all(task.result(timeout=10) == ["topic"] for task in tasks)
        for endpoint, cap in LIMIT.items():
            assert origin.requests[endpoint] > cap
            assert len(origin.clients[endpoint]) == cap, (endpoint, origin.clients)

        # A secondary 403 without Retry-After and a 429 with Retry-After both
        # pause the endpoint before a queued filesystem worker can reach it.
        for endpoint, operation, paths, cli in (
            ("raw", read_byte, data[12:], ("cat", f"{REPO}/file12")),
            ("git", os.listdir, refs[12:], ("ls", "by-ref/org/repo12")),
        ):
            origin.limit.add(endpoint)
            before = origin.requests[endpoint]
            with origin.blocked(pool, endpoint, operation, paths) as tasks:
                assert not any(task.done() for task in tasks)
            for task in tasks:
                error = task.exception(timeout=10)
                assert isinstance(error, OSError) and error.errno == errno.EAGAIN, error
            # A new process must see the deadline stored by the mount.
            result = subprocess.run([binary, *cli], capture_output=True, env=env, timeout=5, check=False)
            assert result.returncode == 1 and b"rate limit" in result.stderr, result
            assert origin.requests[endpoint] - before == LIMIT[endpoint], origin.requests
        origin.add("org/after", {"ok": b"ok"})
        assert os.listdir(point / "org/after") == ["ok"]

    origin.limit.clear()
    env["GHFS_CACHE_DIR"] = str(root / "shutdown")
    with mount(binary, point, env) as proc, ThreadPoolExecutor(16) as pool:
        assert sorted(os.listdir(repo)) == sorted(files)
        with origin.blocked(pool, "raw", read_byte, data) as tasks:
            proc.terminate()
            assert proc.wait(timeout=4) == 0
        assert all(isinstance(task.exception(timeout=3), OSError) for task in tasks)

    shared_processes(binary, root, origin)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    with Metered() as origin, tempfile.TemporaryDirectory(prefix="ghfs-http-", dir="/tmp") as scratch:
        exercise(parser.parse_args().binary.resolve(), Path(scratch), origin)
    print("Connection reuse, per-endpoint concurrency, cooldowns and shutdown passed.")
