"""Benchmark release builds on Linux FUSE, entirely over loopback.

From the repository root on a Tesser workbench with a 1 GiB cgroup
    python3 -B blood/tests/compare.py --blood blood/ghfs [--rust /path/to/ghfs-0.2.2]

All mounts use the same commit and Git smart HTTP server. Blood's additional
Trees and raw-file endpoints use the in-memory GitHub fixture. Measurements
include server work. --delay-ms adds a fixed delay to each online HTTP reply.
--mbps optionally paces response bodies across both origins on one shared
link. This does not model TLS, variable latency, TCP congestion or loss.
The timer covers filesystem operations only. Storage and daemon RSS are sampled
after background prefetch has settled. Every independent scenario gets an
empty cache. "After list" and "after read" rows show an intentional sequence.

--wide N switches to a separate fixture with a single directory of N random
files. List it, stat 128 evenly spaced paths, read those paths, and repeat on
an offline remount. An independent run reads the same files directly. Compare
1000 and 12000 to cross Rust's single-batch limit.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from git_http import GitHttpServer, git
from mount import mounted, unmount
from origin import Origin

SCRIPT = Path(__file__).resolve()

REPO = "bench/project"
ISOLATED = "assets/sample.bin"
COUNT = 128
FILE_BYTES = 32 * 1024


def digest(entries):
    result = hashlib.sha256()
    for name, data in entries:
        result.update(name.encode() + b"\0")
        result.update(len(data).to_bytes(8, "little"))
        result.update(data)
    return result.hexdigest()


def wide_sample(count):
    return [f"wide/f{i * count // COUNT:05}.bin" for i in range(COUNT)]


def probe(repo, action, wide):
    # Run each timed operation in a separate killable process. Hashing, imports
    # and process startup are outside the timed interval for both binaries.
    paths = wide_sample(wide) if wide else []
    start = time.perf_counter_ns()
    entries = []
    if action in ("list", "all"):
        entries.extend((name, b"") for name in sorted(os.listdir(repo)))
    if action in ("read", "all"):
        entries.append((ISOLATED, (repo / ISOLATED).read_bytes()))
    if action in ("scan", "all"):
        for name in sorted(os.listdir(repo / "src")):
            entries.append((f"src/{name}", (repo / "src" / name).read_bytes()))
    if action in ("wide-list", "wide-all"):
        entries.extend((name, b"") for name in sorted(os.listdir(repo / "wide")))
    if action in ("wide-stat", "wide-all"):
        entries.extend((path, (repo / path).stat().st_size.to_bytes(8, "little")) for path in paths)
    if action in ("wide-read", "wide-all"):
        entries.extend((path, (repo / path).read_bytes()) for path in paths)
    elapsed = time.perf_counter_ns() - start
    print(json.dumps((elapsed / 1e6, digest(entries))))


class Offline(Origin):
    def respond(self, *_):
        return 503, b"", {}


def delay_online(api, git_server, milliseconds):
    api.delay = milliseconds / 1000

    class DelayedGit(git_server.http.RequestHandlerClass):
        def send_response(self, code, message=None):
            time.sleep(api.delay)
            super().send_response(code, message)

    git_server.http.RequestHandlerClass = DelayedGit


class ResponseMeter:
    """Count HTTP body bytes after Git compression, excluding HTTP headers.

    A paced run schedules at most 64 KiB per turn. Concurrent streams share
    one clock and sleep outside the lock. A normal run only counts writes.
    """
    def __init__(self, api, git_server, mbps):
        self.lock = threading.Lock()
        self.rate = mbps * 125_000
        self.ready = 0
        self.totals = dict(git_bytes=0, rest_bytes=0, raw_bytes=0)
        self.attach(api.server, git=False)
        self.attach(git_server.http, git=True)

    def attach(self, server, git):
        meter = self

        class Body:
            def __init__(self, stream, key):
                self.stream, self.key = stream, key

            def write(self, data):
                if not meter.rate:
                    with meter.lock:
                        meter.totals[self.key] += len(data)
                    return self.stream.write(data)
                for pos in range(0, len(data), 65536):
                    chunk = memoryview(data)[pos:pos + 65536]
                    with meter.lock:
                        meter.totals[self.key] += len(chunk)
                        meter.ready = max(meter.ready, time.monotonic()) + len(chunk) / meter.rate
                        deadline = meter.ready
                    time.sleep(max(0, deadline - time.monotonic()))
                    self.stream.write(chunk)
                return len(data)

            def flush(self):
                self.stream.flush()

        class Handler(server.RequestHandlerClass):
            def handle_one_request(self):
                stream = self.wfile
                try:
                    super().handle_one_request()
                finally:
                    # The next request on a persistent connection has its own headers.
                    self.wfile = stream

            def end_headers(self):
                super().end_headers()
                key = "git_bytes" if git else "rest_bytes" if self.path.startswith("/repos/") else "raw_bytes"
                self.wfile = Body(self.wfile, key)

        server.RequestHandlerClass = Handler

    def sample(self):
        with self.lock:
            totals = self.totals.copy()
        totals["response_bytes"] = sum(totals.values())
        return totals


def scan_files(rng, random_files):
    files = {"README.md": b"# FUSE comparison\n", ISOLATED: rng.randbytes(1 << 20)}
    for i in range(COUNT):
        if random_files:
            data = rng.randbytes(FILE_BYTES)
        else:
            # Reproducible, compressible text with distinct values on each line.
            lines = [f"const sample_{i:03}_{j:04} = 0x{rng.getrandbits(32):08x};\n" for j in range(1024)]
            data = "".join(lines).encode()[:FILE_BYTES]
        assert len(data) == FILE_BYTES
        files[f"src/f{i:03}.txt"] = data
    return files


def commit_fixture(root, origin, files, *, repo=REPO, remote=None):
    """Use the exact Git tree and commit for the API fixture and the Git server."""
    work = root / "work"
    remote = remote or root / "remote"
    bare = remote / f"{repo}.git"
    work.mkdir(parents=True)
    bare.parent.mkdir(parents=True, exist_ok=True)
    git(work, "init", "-q", "-b", "main", "--object-format=sha1")
    for name, data in files.items():
        path = work / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    git(work, "add", ".")
    git(work, "commit", "-qm", "FUSE comparison")
    head = git(work, "rev-parse", "HEAD").decode().strip()
    tree = git(work, "rev-parse", "HEAD^{tree}").decode().strip()
    git(remote, "clone", "--bare", "-q", str(work), str(bare))
    git(bare, "config", "uploadpack.allowFilter", "true")
    git(bare, "config", "uploadpack.allowAnySHA1InWant", "true")
    git(bare, "repack", "-ad")

    synthetic = origin.add(repo, files)
    assert origin.trees[repo, tree] == origin.trees[repo, synthetic]
    origin.trees[repo, head] = origin.trees[repo, tree]
    origin.files[repo, head] = origin.files.pop((repo, synthetic))
    origin.refs[repo, "HEAD"] = origin.refs[repo, "refs/heads/main"] = head
    return head, remote


def fixture(root, origin, args):
    rng = random.Random(917)
    if args.wide:
        files = {f"wide/f{i:05}.bin": rng.randbytes(args.wide_kib * 1024) for i in range(args.wide)}
    else:
        files = scan_files(rng, args.random_files)
    head, remote = commit_fixture(root, origin, files)
    if args.wide:
        listing = [(Path(path).name, b"") for path in sorted(files)]
        selected = [(path, files[path]) for path in wide_sample(args.wide)]
        sizes = [(path, len(value).to_bytes(8, "little")) for path, value in selected]
        return head, {
            "wide-list": digest(listing), "wide-stat": digest(sizes), "wide-read": digest(selected),
            "wide-all": digest(listing + sizes + selected),
        }, remote
    listing = [(name, b"") for name in sorted({p.split("/")[0] for p in files})]
    isolated = [(ISOLATED, files[ISOLATED])]
    scan = sorted((path, value) for path, value in files.items() if path.startswith("src/"))
    checks = {k: digest(v) for k, v in {
        "list": listing, "read": isolated, "scan": scan, "all": listing + isolated + scan,
    }.items()}
    return head, checks, remote


@contextmanager
def session(binary, impl, root, origin, git_url, offline=False):
    point = root / "mnt"
    point.mkdir(parents=True, exist_ok=True)
    if mounted(point):
        raise RuntimeError(f"unexpected mount at {point}")
    env = dict(
        origin.env, PATH=os.environ["PATH"], HOME=str(root),
        GHFS_CACHE_DIR=str(root / "cache"), GHFS_MOUNT_POINT=str(point),
        GHFS_GIT_BASE_URL=git_url, GHFS_SOCKET=str(root / "daemon.sock"),
    )
    # Exercise both pack implementations against the very same Git backend.
    env["GHFS_GIT_URL"] = git_url
    if impl == "blood-tuned":
        env.update(MALLOC_ARENA_MAX="2", MALLOC_TRIM_THRESHOLD_="131072")
    args = ["daemon"] if impl == "rust" else ["mount", point] + (["--offline"] if offline else [])
    with (root / "mount.log").open("w+b") as log:
        proc = subprocess.Popen([binary, *args], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while not mounted(point):
                if proc.poll() is not None or time.monotonic() > deadline:
                    log.seek(0)
                    raise RuntimeError(f"{impl} mount failed: {log.read()[-2048:]!r}")
                time.sleep(0.02)
            yield proc.pid, point / REPO, root / "cache", memory(proc.pid)
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
                raise
            finally:
                if mounted(point):
                    unmount(point, force=True)
            if proc.returncode:
                log.seek(0)
                raise RuntimeError(f"{impl} exited {proc.returncode}: {log.read()[-2048:]!r}")


def disk_size(cache):
    """Allocated filesystem blocks, including directory entries, as with du."""
    allocated = logical = files = 0
    for directory, _, names in os.walk(cache):
        allocated += os.lstat(directory).st_blocks * 512
        for name in names:
            info = os.lstat(os.path.join(directory, name))
            allocated += info.st_blocks * 512
            logical += info.st_size
            files += 1
    return allocated, logical, files


def memory(pid):
    # RSS includes shared library mappings. Report proportional set size and
    # anonymous memory too, so a separate heap or stack cost is visible.
    fields = {}
    for line in Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines():
        key = line.split(":", 1)[0]
        if key in ("Rss", "Pss", "Anonymous"):
            fields[key.lower() + "_kib"] = int(line.split()[1])
    if len(fields) != 3:
        raise RuntimeError(f"memory statistics unavailable for pid {pid}")
    # VmHWM is cumulative for the daemon's lifetime, including earlier steps.
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            fields["peak_rss_kib"] = int(line.split()[1])
            break
    return fields


def settled(cache, git_server, timeout=60):
    # Include async Rust prefetch and pack decoding in disk and RSS samples.
    # A short quiet interval is excluded from operation timings.
    previous = None
    stable = 0
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with git_server.lock:
            pending = bool(git_server.children)
            requests = len(git_server.requests)
        try:
            current = (requests, disk_size(cache))
        except FileNotFoundError:
            current = None  # A temporary file was just retired.
        if not pending and current and current == previous:
            stable += 1
            if stable >= 4:
                return current[1]
        else:
            stable = 0
        previous = current
        time.sleep(0.05)
    raise RuntimeError("mount did not become idle")


def exercise(impl, binary, trial, root, origin, offline, git_server, expected, wide, meter):
    rows = []
    # Include startup traffic even when a daemon begins revalidating HEAD
    # before the mount becomes visible to the test process.
    before = len(git_server.snapshot()), len(origin.calls), len(offline.calls)
    previous = meter.sample()
    timeout = 60 + (150 * 1024 * 1024 / meter.rate if meter.rate else 0)

    def sample(mount, phase, action, deny=False):
        nonlocal before, previous
        pid, repo, cache, initial = mount
        result = subprocess.check_output(
            [sys.executable, "-B", SCRIPT, "--probe", action, repo, str(wide)], timeout=timeout, text=True,
        )
        elapsed, actual = json.loads(result)
        if actual != expected[action]:
            raise AssertionError(f"wrong bytes or names for {impl} {phase}")
        allocated, logical, files = settled(cache, git_server, timeout)
        totals = meter.sample()
        transfer = {k: value - previous[k] for k, value in totals.items()}
        previous = totals
        git_requests = git_server.snapshot()[before[0]:]
        rest_raw = origin.calls[before[1]:]
        denied = len(offline.calls) - before[2]
        before = before[0] + len(git_requests), before[1] + len(rest_raw), before[2] + denied
        if deny and (git_requests or rest_raw or (impl != "rust" and denied)):
            raise AssertionError(f"{impl} used a live origin or violated --offline")
        blobs = sum(
            (REPO, oid) in origin.blobs
            for request in git_requests for oid in request["wants"]
        )
        raw = sum(path.startswith(f"/{REPO}/") for _, path, _ in rest_raw)
        rows.append(dict(
            trial=trial, impl=impl, phase=phase, ms=elapsed, **memory(pid),
            initial_rss_kib=initial["rss_kib"], initial_anonymous_kib=initial["anonymous_kib"],
            allocated_bytes=allocated, file_bytes=logical, files=files,
            http=len(git_requests) + len(rest_raw), denied=denied,
            git_http=len(git_requests), git_blob_wants=blobs, raw=raw, **transfer,
        ))

    with session(binary, impl, root / "sequence", origin, git_server.url) as mount:
        if wide:
            for action in ("wide-list", "wide-stat", "wide-read"):
                sample(mount, action, action)
        else:
            sample(mount, "root-list", "list")
            sample(mount, "read-after-list", "read")
            sample(mount, "scan-after-read", "scan")
    # Rust attempts to refresh persisted HEAD in the background. Both origins
    # now return 503. Blood also has a real --offline switch, which we enforce.
    with session(binary, impl, root / "sequence", offline, offline.url, True) as mount:
        sample(mount, "offline-remount", "wide-all" if wide else "all", deny=True)
    # Also time an uninterrupted list/read/scan sequence. The staged run
    # deliberately allows background prefetch to finish between operations.
    for action in (("wide-read",) if wide else ("read", "scan", "all")):
        with session(binary, impl, root / action, origin, git_server.url) as mount:
            sample(mount, "cold-" + action, action)
    return rows


def summarize(rows):
    groups = {}
    for row in rows:
        groups.setdefault((row["phase"], row["impl"]), []).append(row)
    return [
        dict(phase=phase, impl=impl, **{
            k: statistics.median(row[k] for row in group)
            for k in group[0] if k not in ("phase", "impl", "trial")
        })
        for (phase, impl), group in sorted(groups.items())
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rust", type=Path, help="legacy Rust ghfs release binary")
    parser.add_argument("--blood", type=Path, required=True, help="Blood ghfs release binary")
    parser.add_argument("--rounds", type=int, default=3, help="independent trials per build")
    parser.add_argument("--random-files", action="store_true", help="incompressible scan data")
    parser.add_argument("--wide", type=int, default=0, metavar="N",
                        help="test a wide directory of N random files with sparse access")
    parser.add_argument("--wide-kib", type=int, default=1, help="KiB per file in the wide fixture")
    parser.add_argument("--delay-ms", type=int, default=0, help="extra delay per online response in ms")
    parser.add_argument("--mbps", type=int, default=0, help="shared response megabits/s, 0 for unlimited")
    parser.add_argument("--include-tuned", action="store_true",
                        help="also test Blood with MALLOC_ARENA_MAX=2 and MALLOC_TRIM_THRESHOLD_=131072")
    parser.add_argument("--json", action="store_true", help="emit all trials and medians as JSON")
    args = parser.parse_args()
    if not sys.platform.startswith("linux") or args.rounds < 1:
        parser.error("Linux FUSE and at least one round are required")
    if not 0 <= args.delay_ms <= 100:
        parser.error("--delay-ms must be between 0 and 100")
    if args.mbps < 0:
        parser.error("--mbps must be nonnegative")
    if args.wide and not (COUNT <= args.wide <= 60000 and args.wide_kib >= 1
                          and args.wide * args.wide_kib <= 128 * 1024):
        parser.error("--wide requires 128 to 60000 files and a total payload of at most 128 MiB")
    binaries = {impl: path.resolve(strict=True) for impl, path in
                (("rust", args.rust), ("blood", args.blood)) if path}
    if args.include_tuned:
        binaries["blood-tuned"] = binaries["blood"]
    hashes = {impl: hashlib.sha256(path.read_bytes()).hexdigest() for impl, path in binaries.items()}
    rows = []
    with tempfile.TemporaryDirectory(prefix="ghfs-compare-", dir="/tmp") as temp, Origin() as api, Offline() as offline:
        root = Path(temp)
        # Avoid a spurious delayed ACK on the fixture's tiny keep-alive replies.
        api.server.RequestHandlerClass.disable_nagle_algorithm = True
        head, expected, remote = fixture(root, api, args)
        server = GitHttpServer(remote, root / "http.jsonl")
        try:
            if args.delay_ms:
                delay_online(api, server, args.delay_ms)
            meter = ResponseMeter(api, server, args.mbps)
            for trial in range(1, args.rounds + 1):
                order = list(binaries)
                offset = (trial - 1) % len(order)
                for impl in order[offset:] + order[:offset]:
                    run = root / f"{trial}-{impl}"
                    pair = exercise(impl, binaries[impl], trial, run, api, offline, server, expected, args.wide, meter)
                    rows.extend(pair)
                    timings = " ".join(f"{r['phase']}={r['ms']:.2f}ms" for r in pair)
                    print(f"Round {trial} {impl} {timings}", flush=True, file=sys.stderr)
        finally:
            server.close()
    medians = summarize(rows)
    if args.json:
        print(json.dumps({
            "commit": head, "binaries": hashes, "random_files": bool(args.wide or args.random_files), "wide": args.wide,
            "scan_files": COUNT, "file_bytes": args.wide_kib * 1024 if args.wide else FILE_BYTES,
            "rounds": args.rounds, "delay_ms": args.delay_ms, "mbps": args.mbps, "medians": medians, "trials": rows,
        }, indent=2))
        return
    print(f"Commit {head}, median of {args.rounds} trials, {args.delay_ms} ms extra per online reply")
    print("Phase             Mount              ms   RSS KiB  Anon KiB   Disk KiB  File KiB  Files  HTTP  Denied  Wants  Raw  Body KiB")
    for row in medians:
        print(f"{row['phase']:17} {row['impl']:11} {row['ms']:9.2f} {row['rss_kib']:9.0f} "
              f"{row['anonymous_kib']:9.0f} "
              f"{row['allocated_bytes']/1024:10.1f} {row['file_bytes']/1024:9.1f} "
              f"{row['files']:6g} {row['http']:5g} {row['denied']:7g} "
              f"{row['git_blob_wants']:6g} {row['raw']:4g} {row['response_bytes']/1024:9.1f}")
    print("Disk includes allocated directory blocks. File KiB sums apparent file lengths.")
    print("HTTP counts online requests per step. Denied counts offline attempts.")
    print("Wants counts requested Git blobs. The offline remount repeats all staged operations.")


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--probe":
        probe(Path(sys.argv[3]), sys.argv[2], int(sys.argv[4]))
    else:
        main()
