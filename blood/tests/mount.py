"""Exercise a real scratch FUSE (Linux) or NFSv3 (macOS) mount against loopback GitHub."""

import argparse
import errno
import fcntl
import mmap
import os
import resource
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path

from origin import Origin

MAC = sys.platform == "darwin"
REPO = "org/repo"
ROWS = 10_000


class MountOrigin(Origin):
    """Hold one download until an unrelated read on the same mount succeeds."""

    def __init__(self):
        super().__init__()
        self.waiting = threading.Event()
        self.release = threading.Event()
        self.checking_ref = threading.Event()
        self.release_ref = threading.Event()
        self.release_ref.set()

    def respond(self, method, path, headers, body):
        if method == "POST" and not self.release_ref.is_set():
            self.checking_ref.set()
            self.release_ref.wait(timeout=10)
        if path.endswith("/slow"):
            self.waiting.set()
            self.release.wait(timeout=10)
        return super().respond(method, path, headers, body)


def mounted(point):
    # Check the OS mount table without issuing a possibly blocking NFS stat.
    if MAC:
        table = subprocess.check_output(["/sbin/mount"], text=True, timeout=5)
        return f" on {point} (" in table
    with open("/proc/self/mountinfo") as table:
        return any(line.split()[4] == str(point) for line in table)


def unmount(point, force=False):
    if MAC:
        args = ["/sbin/umount", *(["-f"] if force else [])]
    else:
        args = ["fusermount3", "-uz" if force else "-u"]
    subprocess.run([*args, point], timeout=10, check=True)


@contextmanager
def mount(binary, point, env, *options):
    with subprocess.Popen(
        [binary, "mount", point, *options], env=env, stderr=subprocess.PIPE, text=True
    ) as proc:
        try:
            deadline = time.monotonic() + 10
            while not mounted(point):
                if proc.poll() is not None:
                    raise AssertionError(f"Mount failed ({proc.returncode}): {proc.stderr.read()}")
                if time.monotonic() > deadline:
                    raise TimeoutError(f"Mount did not appear at {point}")
                time.sleep(0.05)
            yield proc
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            try:
                _, error = proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.communicate()
                raise
            finally:
                if mounted(point):
                    unmount(point, force=True)
                    raise AssertionError("Mount required forced cleanup")
            assert proc.returncode == 0, (proc.returncode, error)


@contextmanager
def mapped(path, expected):
    with path.open("rb", buffering=0) as source:
        # Warm from this thread first. A page fault while holding Python's GIL
        # would otherwise keep this same process's fixture server from replying.
        assert source.read() == expected
        fd = source.fileno()

        def view(flags):
            return mmap.mmap(fd, 0, flags=flags, prot=mmap.PROT_READ)

        with view(mmap.MAP_PRIVATE) as private, view(mmap.MAP_SHARED) as shared:
            assert private[:] == shared[:] == expected
            yield source
            assert os.pread(fd, len(expected), 0) == private[:] == shared[:] == expected


def linux_snapshots(point, origin, cli):
    # Reusing a pathname's kernel inode can silently mix old mappings and new
    # reads even if normal read(2) still returns the right bytes on each fd.
    name = "org/snapshots"
    root = point / name
    target = root / "mapped"
    first = b"a" * 65_536
    second = b"b" * len(first)
    children = [f"item{i:04d}" for i in range(2048)]
    # The old listing's last page and the new listing's first page share
    # one name. Resuming a stale stream must not reinstall its former inode.
    changed = [children[-1], *(f"next{i:04d}" for i in range(len(children)))]
    files = {"mapped": first, "swap": b"file", "cold": b"x" * (2 << 20) + b"tail"}
    # Near Linux PATH_MAX with a final component of exactly 255 UTF-8 bytes.
    deep = "/".join(["d" * 195] * 18 + ["λ" * 127 + "z"])
    files[deep] = b"deep"
    files["link-bytes"] = ("120000", b"\xff")
    files.update({f"folder/{child}": b"child" for child in children})
    files.update({f"stable/{child}": b"child" for child in children})
    head = origin.add(name, files)
    origin.refs[name, "refs/heads/main"] = head
    refs = point / "by-ref" / name
    pinned = refs / head / "mapped"
    branch = refs / "main/mapped"
    # A different interpreter can fault in completely cold pages while this
    # process runs the fixture HTTP server.
    probe = """
import mmap, sys
with open(sys.argv[1], "rb") as f:
    with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as pages:
        sys.stdout.buffer.write(pages[-4:])
"""
    assert subprocess.check_output([sys.executable, "-c", probe, root / "cold"], timeout=10) == b"tail"
    assert (root / deep).read_bytes() == files[deep]
    assert os.readlink(os.fsencode(root / "link-bytes")) == b"\xff"
    with ExitStack() as stack:
        old = stack.enter_context(mapped(target, first))
        old_file = stack.enter_context((root / "swap").open("rb"))
        # Read just the first entry of each listing before replacing its
        # parent. The remaining names span several kernel directory pages.
        streams = [stack.enter_context(os.scandir(root / name)) for name in ("folder", "stable") * 2]
        for entries in streams:
            assert next(entries).name == children[0]
        prior = os.fstat(old.fileno())
        directory = root.stat()
        assert prior.st_mtime_ns == directory.st_mtime_ns > 0
        for alias in (pinned, branch):
            alias_file = stack.enter_context(mapped(alias, first))
            attrs = os.fstat(alias_file.fileno())
            assert os.path.samestat(prior, attrs) and attrs.st_mtime_ns == prior.st_mtime_ns
            assert alias.parent.stat().st_ino != directory.st_ino
        assert (root / "folder").is_dir()
        assert cli("refresh", name) == head
        with os.scandir(root) as entries:
            assert next(e.inode() for e in entries if e.name == target.name) == prior.st_ino
        files = {"mapped": second, "swap/a": b"child", "folder": b"file"}
        files.update({f"stable/{child}": b"replacement" for child in changed})
        replacement = origin.add(name, files)
        origin.refs[name, "refs/heads/main"] = replacement
        assert cli("refresh", name) == replacement
        assert cli("refresh", name, "--ref", "main") == replacement
        deadline = time.monotonic() + 8
        while (
            target.stat().st_ino == prior.st_ino
            or branch.stat().st_ino == prior.st_ino
            or not (root / "swap").is_dir()
            or not (root / "folder").is_file()
        ):
            if time.monotonic() > deadline:
                raise AssertionError("Existing entries did not change type and inode after refresh")
            time.sleep(0.1)
        with mapped(target, second) as new:
            current = os.fstat(new.fileno())
            assert current.st_ino != prior.st_ino
            assert os.path.samestat(current, branch.stat()) and branch.read_bytes() == second
            assert os.path.samestat(prior, pinned.stat()) and pinned.read_bytes() == first
            assert current.st_mtime_ns == root.stat().st_mtime_ns > directory.st_mtime_ns
            assert os.fstat(old.fileno()).st_mtime_ns == prior.st_mtime_ns
            assert old_file.read() == (root / "folder").read_bytes() == b"file"
            assert (root / "swap/a").read_bytes() == b"child"
            # Same directory inode, different listing. Closing the old
            # streams must not free the view held by the new stream.
            latest = stack.enter_context(os.scandir(root / "stable"))
            assert next(latest).name == changed[0]
            shared = root / "stable" / changed[0]
            assert shared.read_bytes() == b"replacement"
            with ThreadPoolExecutor(4) as pool:
                for remaining in pool.map(list, streams):
                    assert [e.name for e in remaining] == children[1:]
            assert shared.read_bytes() == b"replacement"
            assert not (root / "stable" / children[-2]).exists()
            assert [e.name for e in latest] == changed[1:]
            with os.scandir(root) as entries:
                for entry in entries:
                    assert entry.inode() == entry.stat().st_ino
    print("Private/shared mappings, inode identity, file type changes and timestamps passed.", flush=True)


def linux_shutdown(binary, point, env, origin):
    # The server withholds the response until the daemon is gone. Both a
    # request worker and an asynchronous refresh must notice the stop signal.
    name = "org/shutdown"
    repo = point / name
    origin.add(name, {"slow": b"unpublished", "warm": b"ready"})
    with ExitStack() as stack:
        proc = stack.enter_context(mount(binary, point, env))
        pool = stack.enter_context(ThreadPoolExecutor(4))
        # A read-only descriptor can close after shutdown, even if this is
        # the first close and the kernel has never sent a FLUSH before.
        source = stack.enter_context((repo / "warm").open("rb"))
        assert source.read() == b"ready"
        origin.waiting.clear()
        origin.release.clear()
        try:
            readers = [pool.submit((repo / "slow").read_bytes) for _ in range(4)]
            assert origin.waiting.wait(timeout=5)
            proc.terminate()
            assert proc.wait(timeout=4) == 0
        finally:
            origin.release.set()
        source.close()
        assert all(isinstance(job.exception(timeout=2), OSError) for job in readers)

    with mount(binary, point, dict(env, GHFS_HEAD_TTL="0")) as proc:
        origin.checking_ref.clear()
        origin.release_ref.clear()
        try:
            assert (repo / "warm").read_bytes() == b"ready"
            assert origin.checking_ref.wait(timeout=5)
            proc.terminate()
            assert proc.wait(timeout=4) == 0
        finally:
            origin.release_ref.set()

    # A separate CLI owns the key lock. Stopping the mount must neither
    # wait for that process nor interfere with its download.
    with ExitStack() as stack:
        proc = stack.enter_context(mount(binary, point, env))
        pool = stack.enter_context(ThreadPoolExecutor(1))
        source = stack.enter_context((repo / "slow").open("rb"))
        origin.waiting.clear()
        origin.release.clear()
        with subprocess.Popen([binary, "cat", f"{name}/slow"], env=env, stdout=subprocess.PIPE) as cli:
            try:
                assert origin.waiting.wait(timeout=5)
                reader = pool.submit(source.read)
                time.sleep(0.1)
                assert not reader.done()
                proc.terminate()
                assert proc.wait(timeout=4) == 0
                assert isinstance(reader.exception(timeout=2), OSError)
            finally:
                origin.release.set()
            assert cli.communicate(timeout=5)[0] == b"unpublished" and cli.returncode == 0
    # A concurrent prune holds this lock across transactions. The filesystem
    # must still stop while its statfs call is waiting on the other process.
    with mount(binary, point, env) as proc, ThreadPoolExecutor(1) as pool:
        lock = os.open(Path(env["GHFS_CACHE_DIR"]) / "v4", os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX)
            reader = pool.submit(os.statvfs, point)
            time.sleep(0.1)
            assert not reader.done()
            proc.terminate()
            assert proc.wait(timeout=4) == 0
            assert isinstance(reader.exception(timeout=2), OSError)
        finally:
            os.close(lock)
    print("Shutdown passed during a blocked download, background refresh and cross-process lock waits.")


def directory_scan(path, names, origin):
    times = []
    for _ in range(2):
        calls = len(origin.calls)
        start = time.monotonic()
        assert sorted(os.listdir(path)) == names
        times.append(time.monotonic() - start)
    print(f"Listed {len(names):,} entries in {times[0]:.3f}s cold and {times[1]:.3f}s warm.", flush=True)
    if not MAC:
        # READDIRPLUS supplies attributes and a matching inode without a
        # separate tree traversal for each child in a metadata-heavy scan.
        start = time.monotonic()
        with os.scandir(path) as entries:
            seen = set()
            for entry in entries:
                attrs = entry.stat()
                assert attrs.st_ino == entry.inode() and attrs.st_size == len(entry.name)
                seen.add(attrs.st_ino)
        assert len(seen) == len(names)
        print(f"Scanned attributes for {len(seen):,} entries in {time.monotonic() - start:.3f}s.")
        # 256 separate copies of this packed listing exceed the stream
        # budget. Concurrent readers should all share the live snapshot.
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        with ExitStack() as stack:
            for _ in range(min(256, max(1, soft - 32))):
                stream = stack.enter_context(os.scandir(path))
                assert next(stream).name == names[0]
    assert len(origin.calls) == calls, "Warm directory listing fetched remote data"


def exercise(binary, root, origin):
    point = root / "mnt"
    point.mkdir()
    env = dict(
        origin.env, GHFS_HEAD_TTL="7200", GHFS_CACHE_DIR=str(root / "cache"), PATH=os.environ["PATH"]
    )

    def cli(*args):
        return subprocess.check_output([binary, *args], env=env, text=True, timeout=20).strip()

    repo = point / REPO
    refs = point / "by-ref" / REPO
    long = "folder" * 15 + "/" + "a" * 120
    data = bytes(range(251)) * 16_000
    files = {
        "README": b"original contents\n",
        "tool": ("100755", b"#!/bin/sh\necho ghfs\n"),
        "link": ("120000", b"README"),
        "invalid-link": ("120000", b"README\0other"),
        "slow": b"waited for fast\n",
        "fast": b"independent read\n",
        "big.bin": data,
        "empty": b"",
        "unread": b"original, first read after HEAD moves\n",
        long: b"long name\n",
        long + "-other": b"same prefix\n",
    }
    names = [f"f{i:05d}" for i in range(ROWS)]
    files.update({f"many/{name}": name.encode() for name in names})
    head = origin.add(REPO, files)
    origin.add(REPO, files, "main")
    origin.add(REPO, {"README": b"topic\n"}, "topic/one")
    origin.add(REPO, {"README": b"tag\n"}, "refs/tags/v1")
    cli("cache", "limit", "32m")

    # Refuse to hide an existing directory's contents.
    sentinel = point / "sentinel"
    sentinel.touch()
    trial = subprocess.run([binary, "mount", point], check=False, env=env, capture_output=True, timeout=10)
    assert trial.returncode == 1 and not mounted(point) and sentinel.is_file(), trial
    assert b"empty directory" in trial.stderr, trial.stderr
    sentinel.unlink()

    with mount(binary, point, env) as proc:
        assert "by-ref" in os.listdir(point)
        assert not (point / "org/.git").exists()
        assert not (point / "by-ref/org/.git").exists()
        assert all("/org/.git/" not in path and "/org/.git.git/" not in path for _, path, _ in origin.calls)
        assert sorted(os.listdir(repo)) == sorted({name.split("/")[0] for name in files})
        directory_scan(repo / "many", names, origin)
        assert origin.calls and all(
            method == "POST" or "/git/trees/" in path for method, path, _ in origin.calls
        ), origin.calls
        assert stat.S_IMODE(repo.stat().st_mode) == 0o500
        assert stat.S_IMODE((repo / "tool").stat().st_mode) == 0o500
        assert stat.S_IMODE((repo / "README").stat().st_mode) == 0o400
        assert (repo / "README").stat().st_uid == os.getuid()
        if not MAC:
            # A direct posix_spawn can hold the GIL until execve returns.
            # Start a local shell first so the fixture can serve the cold
            # executable while the kernel reads it through FUSE.
            command = ["/bin/sh", "-c", 'exec "$1"', "sh", repo / "tool"]
            assert subprocess.check_output(command, timeout=5) == b"ghfs\n"
            linux_snapshots(point, origin, cli)
        try:
            (repo / "new").write_bytes(b"forbidden")
        except OSError as error:
            assert error.errno in (errno.EROFS, errno.EACCES, errno.EPERM), error
        else:
            raise AssertionError("Write to read-only filesystem succeeded")
        assert (repo / "empty").read_bytes() == b""
        assert os.readlink(repo / "link") == "README"
        assert (repo / "link").read_bytes() == files["README"]
        try:
            os.readlink(repo / "invalid-link")
        except OSError as error:
            assert error.errno == errno.EIO, error
        else:
            raise AssertionError("readlink accepted an embedded NUL")
        assert sorted(os.listdir(refs)) == ["main", "topic%2Fone", "v1"]
        for ref, expected in [
            (head, files["README"]),
            ("main", files["README"]),
            ("topic%2Fone", b"topic\n"),
            ("v1", b"tag\n"),
        ]:
            assert (refs / ref / "README").read_bytes() == expected
        assert (repo / (long + "-other")).read_bytes() == files[long + "-other"]
        with (repo / "big.bin").open("rb") as large:
            large.seek(len(data) - 4097)
            assert large.read(8192) == data[-4097:] and large.read(1) == b""
        assert (repo / "big.bin").read_bytes() == data
        capacity = os.statvfs(point)
        assert capacity.f_blocks * capacity.f_frsize == 32 << 20, capacity
        print(
            "Read-only modes, refs, lazy listings, ranges, symlinks and cache capacity passed.", flush=True
        )

        with ThreadPoolExecutor(8) as pool:
            slow = [pool.submit((repo / "slow").read_bytes) for _ in range(4)]
            try:
                assert origin.waiting.wait(timeout=5)
                assert pool.submit((repo / "fast").read_bytes).result(timeout=5) == files["fast"]
            finally:
                origin.release.set()
            assert all(read.result(timeout=5) == files["slow"] for read in slow)
            assert sum(path.endswith("/slow") for _, path, _ in origin.calls) == 1

            with (repo / "unread").open("rb") as old, (repo / long).open("rb") as old_long:
                assert sorted(os.listdir(repo / "many")) == names
                paths = [repo / "many" / name for name in names[::100]]
                assert list(pool.map(Path.read_bytes, paths)) == [p.name.encode() for p in paths]
                rss = subprocess.check_output(
                    ["ps", "-o", "rss=", "-p", str(proc.pid)], text=True, timeout=5
                )
                print(
                    f"Read {len(paths)} files concurrently. Mount RSS after reads: {int(rss):,} KiB.",
                    flush=True,
                )

                updated = {"README": b"updated\n", "unread": b"changed\n", "new.txt": b"new\n"}
                new_head = origin.add(REPO, updated)
                origin.add(REPO, updated, "main")
                assert cli("refresh", REPO) == new_head
                assert cli("refresh", REPO, "--ref", "main") == new_head
                deadline = time.monotonic() + 12
                while (repo / "README").read_bytes() != updated["README"] or (
                    refs / "main/README"
                ).read_bytes() != updated["README"]:
                    if time.monotonic() > deadline:
                        raise AssertionError("The mount did not pick up a refreshed HEAD and branch")
                    time.sleep(0.25)
                assert (repo / "new.txt").read_bytes() == updated["new.txt"]
                assert (refs / head / "README").read_bytes() == files["README"]
                assert old_long.read() == files[long]
                cli("prune")
                assert old.read() == files["unread"]
        # Warm both versions after the purge, independently of the kernel page cache.
        assert cli("cat", f"{REPO}/README") == "updated"
        assert cli("cat", f"{REPO}/README", "--ref", head) == "original contents"
        unmount(point)
        assert proc.wait(timeout=10) == 0

    before = len(origin.calls)
    with mount(binary, point, env, "--offline"):
        assert (repo / "README").read_bytes() == updated["README"]
        assert (refs / head / "README").read_bytes() == files["README"]
        assert not (repo / "missing").exists()
        assert len(origin.calls) == before
    print("Ref refresh, pinned descriptors, pruning, external unmount and offline remount passed.")

    # Refresh a stale cached ref while keeping the old view available. Holding
    # ls-refs on the server makes this independent of actual network speed.
    origin.add(REPO, {"README": b"background refresh\n"})
    origin.release_ref.clear()
    with mount(binary, point, dict(env, GHFS_HEAD_TTL="0")) as proc:
        with ThreadPoolExecutor(1) as pool:
            read = pool.submit((repo / "README").read_bytes)
            try:
                assert origin.checking_ref.wait(timeout=5)
                assert read.result(timeout=5) == updated["README"]
            finally:
                origin.release_ref.set()
        deadline = time.monotonic() + 12
        while (repo / "README").read_bytes() != b"background refresh\n":
            if time.monotonic() > deadline:
                raise AssertionError("A stale HEAD did not update in the background")
            time.sleep(0.25)
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=10) == 0
    print("Stale reads during a blocked background refresh and Ctrl-C unmount passed.")
    if MAC:
        # launchd restarts the service on the same path. A client can still
        # have the old directory and a file open when the service stops.
        with ExitStack() as clients:
            with mount(binary, point, env, "--offline"):
                names = clients.enter_context(os.scandir(repo))
                next(names)
                client = clients.enter_context((repo / "README").open("rb"))
                assert client.read(1) == b"b"
        with mount(binary, point, env, "--offline"):
            assert (repo / "README").read_bytes() == b"background refresh\n"
        print("NFS released a busy mount on SIGTERM and restarted on the same path.")
    else:
        linux_shutdown(binary, point, env, origin)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    binary = parser.parse_args().binary.resolve()
    scratch = Path(tempfile.mkdtemp(prefix="ghfs-mount-", dir="/tmp")).resolve()
    try:
        with MountOrigin() as server:
            exercise(binary, scratch, server)
    finally:
        if mounted(scratch / "mnt"):
            unmount(scratch / "mnt", force=True)
        shutil.rmtree(scratch)
