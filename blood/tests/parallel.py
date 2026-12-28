"""Benchmark cold parallel reads through Linux FUSE against a loopback Git repository.

    python3 -B blood/tests/parallel.py --binary blood/ghfs [--baseline /tmp/old-ghfs]

Each trial lists the target directories and immediately reads 256 distinct
4 KiB text files with eight workers. "Nearby" is a contiguous slice in a
2,048-file directory. "Scattered" shuffles evenly spaced paths. Multi-directory
trials interleave four directories. --workload full reads one whole directory.
--workload broad reads one file in each of 256 two-file directories, and
--workload pairs reads both files in each of the first 128 directories.

Git upload-pack runs behind real Git smart HTTP. Trees and raw bodies use the
same commit in a loopback fixture. Each online reply has 0 or 20 ms of added
delay by default. This includes local server work, with no bandwidth shaping.
Blob counts include all requested object IDs, repeats and failed attempts.
Every file has distinct bytes and a distinct ID. Timings separate initial
listing from file reads. Each reported column uses its own median.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote

from compare import (
    REPO,
    delay_online,
    digest,
    memory,
    session,
    settled,
    summarize,
)
from git_http import GitHttpServer, git
from origin import Origin, object_id

SCRIPT = Path(__file__).resolve()
DIRECTORIES = 4
WIDTH = 2048
READS = 256
FILE_BYTES = 4096
WORKLOADS = ("nearby", "scattered", "multi-nearby", "multi-scattered")
READS_PER_SMALL_DIR = {"broad": 1, "pairs": 2}


def filename(directory, index):
    return f"src{directory}/f{index:04}.js"


def selection(workload):
    if workload in READS_PER_SMALL_DIR:
        n = READS_PER_SMALL_DIR[workload]
        return [filename(DIRECTORIES + d, i) for d in range(READS // n) for i in range(n)]
    dirs = DIRECTORIES if workload.startswith("multi-") else 1
    count = WIDTH if workload == "full" else READS // dirs
    if workload.endswith("scattered"):
        positions = list(range(0, WIDTH, WIDTH // count))
        random.Random(327).shuffle(positions)
    else:
        start = (WIDTH - count) // 2
        positions = range(start, start + count)
    return [filename(d, i) for i in positions for d in range(dirs)]


def fixture(root, api, small_dirs=0):
    """Import unique source files directly into a bare repo without a working tree."""
    rng = random.Random(245)
    files = {}
    stream = bytearray(
        b"commit refs/heads/main\ncommitter GHFS <bench@example.invalid> 1704067200 +0000\n"
        b"data 8\nparallel\n"
    )
    for directory in range(DIRECTORIES + small_dirs):
        for i in range(WIDTH if directory < DIRECTORIES else 2):
            name = filename(directory, i)
            lines = [f"// {name}"]
            lines.extend(f'const v{j:02} = "{rng.randbytes(16).hex()}";' for j in range(63))
            data = b"".join(line.encode().ljust(63) + b"\n" for line in lines)
            assert len(data) == FILE_BYTES
            files[name] = data
            stream.extend(f"M 100644 inline {name}\ndata {len(data)}\n".encode())
            stream.extend(data)
            stream.extend(b"\n")
    stream.extend(b"\ndone\n")
    remote = root / "remote"
    bare = remote / f"{REPO}.git"
    git(root, "init", "-q", "--bare", "-b", "main", "--object-format=sha1", str(bare))
    git(bare, "config", "uploadpack.allowAnySHA1InWant", "true")
    git(bare, "config", "uploadpack.allowFilter", "true")
    git(bare, "fast-import", "--quiet", "--done", data=stream)
    head = git(bare, "rev-parse", "HEAD").decode().strip()
    tree = git(bare, "rev-parse", "HEAD^{tree}").decode().strip()
    fake = api.add(REPO, files)
    assert len(api.blobs) == len(files)
    assert api.trees[REPO, tree] == api.trees[REPO, fake]
    api.trees[REPO, head] = api.trees[REPO, tree]
    api.files[REPO, head] = api.files.pop((REPO, fake))
    api.refs[REPO, "HEAD"] = api.refs[REPO, "refs/heads/main"] = head
    return head, remote, files


def probe(repo, workload, workers):
    # A separate, killable client keeps a blocked kernel read from hanging
    # the harness. Hashing, thread startup and path generation are untimed.
    names = selection(workload)
    paths = [repo / name for name in names]
    folders = sorted({path.parent for path in paths})
    expected = [f"f{i:04}.js" for i in range(2 if workload in READS_PER_SMALL_DIR else WIDTH)]
    with ThreadPoolExecutor(workers) as pool:
        ready = threading.Barrier(workers + 1, timeout=10)
        for _ in range(workers):
            pool.submit(ready.wait)
        ready.wait()
        start = time.perf_counter_ns()
        for folder in folders:
            if sorted(os.listdir(folder)) != expected:
                raise AssertionError(f"wrong listing for {folder}")
        listed = time.perf_counter_ns()
        bodies = list(pool.map(Path.read_bytes, paths))
        end = time.perf_counter_ns()
    print(json.dumps({
        "list_ms": (listed - start) / 1e6, "read_ms": (end - listed) / 1e6,
        "total_ms": (end - start) / 1e6, "digest": digest(zip(names, bodies)),
    }))


def traffic(api_calls, git_requests, head, ids, names, *, cold=True):
    prefix = f"/{REPO}/{head}/"
    raw, rest, heads, blobs = [], 0, 0, []
    for method, path, _ in api_calls:
        if path.startswith(prefix):
            if method == "HEAD":
                heads += 1
            else:
                raw.append(ids[unquote(path[len(prefix):])])
        elif path.startswith(f"/repos/{REPO}/"):
            rest += 1
            if "/git/blobs/" in path:
                blobs.append(path.rsplit("/", 1)[1])
        else:
            raise AssertionError(f"unexpected request {method} {path}")
    known = set(ids.values())
    batches = [[oid for oid in request["wants"] if oid in known] for request in git_requests]
    wants = [oid for batch in batches for oid in batch]
    counts = Counter(raw + blobs + wants)
    requested = sum(counts.values())
    read = {ids[name] for name in names}
    if cold and read - counts.keys():
        raise AssertionError("read a blob that was never requested on an empty cache")
    return {
        "http": len(api_calls) + len(git_requests), "rest": rest, "raw": len(raw), "heads": heads,
        "git": len(git_requests), "git_wants": len(wants), "max_batch": max(map(len, batches), default=0),
        "read": len(read), "requested": requested, "unique": len(counts),
        "unused": len(counts.keys() - read), "duplicates": requested - len(counts),
        "raw_and_git": len(set(raw) & set(wants)), "git_duplicates": len(wants) - len(set(wants)),
    }


def trial(root, binary, label, api, server, head, files, ids, workload, workers, delay, number):
    names = selection(workload)
    expected = digest((name, files[name]) for name in names)
    start_api, start_git = len(api.calls), len(server.snapshot())
    with session(binary, "blood", root, api, server.url) as (pid, repo, cache, initial):
        output = subprocess.check_output(
            [sys.executable, "-B", SCRIPT, "--probe", repo, workload, str(workers)],
            timeout=max(90, len(names) * (delay + 40) / 1000), text=True,
        )
        result = json.loads(output)
        if result.pop("digest") != expected:
            raise AssertionError(f"incorrect file data for {label} {workload}")
        allocated, _, _ = settled(cache, server)
        usage = memory(pid)
    transfers = traffic(api.calls[start_api:], server.snapshot()[start_git:], head, ids, names)
    return dict(
        impl=label, phase=f"{workload}@{delay}ms", trial=number, delay_ms=delay,
        initial_rss_kib=initial["rss_kib"], disk_kib=allocated / 1024, **usage, **result, **transfers,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True, type=Path, help="Blood ghfs release binary")
    parser.add_argument("--baseline", type=Path, help="pair each trial with an older Blood binary")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--delay-ms", action="append", type=int, help="repeatable, default 0 and 20")
    parser.add_argument("--workload", action="append", choices=(*WORKLOADS, "full", *READS_PER_SMALL_DIR), help="repeatable")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    delays = args.delay_ms or [0, 20]
    if not sys.platform.startswith("linux") or args.rounds < 1 or not 1 <= args.workers <= 64:
        parser.error("requires Linux FUSE, at least one round and 1 to 64 workers")
    if not all(0 <= delay <= 100 for delay in delays):
        parser.error("delay must be between 0 and 100 ms")
    binaries = [("candidate", args.binary.resolve(strict=True))]
    if args.baseline:
        binaries.insert(0, ("baseline", args.baseline.resolve(strict=True)))
    rows = []
    workloads = args.workload or WORKLOADS
    small_dirs = READS if any(name in READS_PER_SMALL_DIR for name in workloads) else 0
    with tempfile.TemporaryDirectory(prefix="ghfs-parallel-", dir="/tmp") as temp, Origin() as api:
        root = Path(temp)
        api.server.RequestHandlerClass.disable_nagle_algorithm = True
        head, remote, files = fixture(root, api, small_dirs)
        ids = {name: object_id("blob", data) for name, data in files.items()}
        for delay in delays:
            server = GitHttpServer(remote, root / "git.jsonl")
            api.delay = 0
            try:
                if delay:
                    delay_online(api, server, delay)
                for number in range(1, args.rounds + 1):
                    for workload in workloads:
                        for label, binary in binaries if number % 2 else reversed(binaries):
                            run = root / f"run{len(rows)}"
                            row = trial(run, binary, label, api, server, head, files, ids,
                                        workload, args.workers, delay, number)
                            rows.append(row)
                            print(f"{number} {label} {row['phase']} {row['read_ms']:.1f}ms reads, "
                                  f"{row['raw']} raw, {row['git']} Git, {row['requested']} requested, "
                                  f"{row['duplicates']} duplicate, {row['unused']} unused", file=sys.stderr, flush=True)
            finally:
                server.close()
    medians = summarize(rows)
    if args.json:
        print(json.dumps({
            "commit": head, "workers": args.workers, "rounds": args.rounds, "file_bytes": FILE_BYTES,
            "binaries": {key: hashlib.sha256(path.read_bytes()).hexdigest() for key, path in binaries},
            "directories": DIRECTORIES, "files_per_directory": WIDTH, "two_file_directories": small_dirs,
            "medians": medians, "trials": rows,
        }, indent=2))
        return
    print(f"Commit {head}, {args.workers} workers, median of {args.rounds} trials")
    print("Workload and delay     Build       List ms  Read ms  REST  Raw  Git  Wants  Read  Requested  Dups  Unused  Disk KiB  RSS KiB")
    for row in medians:
        print(f"{row['phase']:22} {row['impl']:9} {row['list_ms']:8.1f} {row['read_ms']:8.1f} "
              f"{row['rest']:5g} {row['raw']:4g} {row['git']:4g} {row['git_wants']:6g} "
              f"{row['read']:5g} {row['requested']:10g} {row['duplicates']:5g} {row['unused']:7g} "
              f"{row['disk_kib']:9.1f} {row['rss_kib']:8g}")
    print("Requested counts all blob requests. Dups counts repeated IDs. Unused counts distinct IDs never read.")


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--probe":
        probe(Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]))
    else:
        main()
