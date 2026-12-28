"""Measure retained daemon memory across Linux FUSE reads.

    python3 -B blood/tests/memory.py --binary blood/ghfs [--baseline /tmp/previous]
    python3 -B blood/tests/memory.py --binary blood/ghfs --search
    python3 -B blood/tests/memory.py --binary blood/ghfs --search --rust /path/to/ghfs-0.2.2

Each trial downloads distinct files from a loopback origin into an empty
cache, then reads them again on a fresh offline mount. The first three
groups are sequential. The last has eight concurrent readers. Each phase
reports its own elapsed time including byte verification. Daemon memory is
sampled after close. Peak RSS is cumulative within one mount.

With --search, run four-way ripgrep over 32 distinct 2 MiB repositories on
one mount. Report cumulative command time and retained memory after 1, 8,
16, 24 and 32 repositories. This exposes worker churn across short searches.
Add --rust to serve the same commits through a real loopback Git HTTP server
for every build. Memory covers the daemon process alone. In this mode disk
and HTTP counts include background activity after each batch of commands.
"""

import argparse
import hashlib
import json
import os
import random
import shutil
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path

from compare import REPO, commit_fixture, memory, session, settled, summarize
from git_http import GitHttpServer
from origin import Origin
from search import probe, sources

GROUPS = (("16x1MiB", 16, 1), ("8x4MiB", 8, 4), ("4x12MiB", 4, 12), ("parallel", 8, 6))
SEARCH_REPOS = range(1, 33)


def search_fixture(api, git_root):
    files = sources()
    names = sorted(files)
    with tempfile.TemporaryDirectory(prefix="ghfs-source-", dir="/tmp") as temp:
        for name, data in files.items():
            path = Path(temp) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        _, template = probe(Path(temp), "rg", names, "memory", False)
    expected = {}
    for index in SEARCH_REPOS:
        # Search the final line so every result identifies this repository.
        # The template from probe() excludes the terminating newline.
        marker = f"{index:08d}".encode()
        blobs = {name: data[:-len(marker)-1] + marker + b"\n" for name, data in files.items()}
        expected[index] = [line[:-len(marker)] + marker for line in template]
        repo = f"{REPO}-{index}"
        if git_root is None:
            api.add(repo, blobs)
        else:
            commit_fixture(git_root / str(index), api, blobs, repo=repo, remote=git_root / "remote")
    return names, expected


def search_trial(binary, label, number, api, fixture):
    names, expected, server = fixture
    rows = []
    elapsed = 0
    start_api = len(api.calls)
    start_git = len(server.snapshot()) if server else 0
    git_url = server.url if server else api.url
    with tempfile.TemporaryDirectory(prefix="ghfs-search-memory-", dir="/tmp") as temp:
        with session(binary, label, Path(temp), api, git_url) as (pid, repo, cache, _):
            for index in SEARCH_REPOS:
                path = repo.with_name(f"{repo.name}-{index}")
                ms, actual = probe(path, "rg", names, "memory", False)
                if actual != expected[index]:
                    raise AssertionError(f"wrong ripgrep output for repository {index}")
                elapsed += ms
                # Let asynchronous FUSE RELEASE requests finish outside the timer.
                time.sleep(0.025)
                if index == 1 or index % 8 == 0:
                    extra = {}
                    if server:
                        allocated, logical, count = settled(cache, server)
                        git = len(server.snapshot()) - start_git
                        calls = api.calls[start_api:]
                        rest = sum(path.startswith("/repos/") for _, path, _ in calls)
                        extra = dict(allocated_bytes=allocated, file_bytes=logical, files=count,
                                     git_http=git, rest=rest, raw=len(calls) - rest, http=git + len(calls))
                    rows.append(dict(phase=f"search/{index:02d}", impl=label, trial=number,
                                     read_ms=elapsed, **memory(pid), **extra))
    return rows


def trial(binary, label, number, api, files):
    rows = []
    with tempfile.TemporaryDirectory(prefix="ghfs-memory-", dir="/tmp") as temp:
        for offline in (False, True):
            mode = "offline" if offline else "cold"
            api.calls.clear()
            with session(binary, "blood", Path(temp), api, api.url, offline) as (pid, repo, _, _):
                if set(os.listdir(repo)) != files.keys():
                    raise AssertionError("unexpected directory contents")

                def read(name):
                    if (repo / name).read_bytes() != files[name]:
                        raise AssertionError(f"incorrect bytes in {name}")

                for group, count, _ in GROUPS:
                    names = [f"{group}-{i}" for i in range(count)]
                    start = time.monotonic()
                    if group == "parallel":
                        with ThreadPoolExecutor(count) as pool:
                            list(pool.map(read, names))
                    else:
                        for name in names:
                            read(name)
                    elapsed = (time.monotonic() - start) * 1000
                    # FUSE RELEASE is asynchronous with respect to close(2).
                    time.sleep(0.025)
                    rows.append(dict(phase=f"{mode}/{group}", impl=label, trial=number,
                                     read_ms=elapsed, **memory(pid)))
            if offline and api.calls:
                raise AssertionError("offline mount contacted the origin")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, help="older Blood release binary")
    parser.add_argument("--rust", type=Path, help="compare with a Rust release using Git HTTP (--search only)")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--search", action="store_true", help="search 32 repositories on one mount")
    args = parser.parse_args()
    if not sys.platform.startswith("linux") or args.rounds < 1:
        parser.error("requires Linux FUSE and at least one round")
    if args.search and not shutil.which("rg"):
        parser.error("--search requires ripgrep")
    if args.rust and (not args.search or not shutil.which("git")):
        parser.error("--rust requires --search and Git")
    binaries = [("candidate", args.binary.resolve(strict=True))]
    if args.baseline:
        binaries.insert(0, ("baseline", args.baseline.resolve(strict=True)))
    if args.rust:
        binaries.insert(0, ("rust", args.rust.resolve(strict=True)))
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in binaries}
    rows = []
    with Origin() as api, ExitStack() as stack:
        api.server.RequestHandlerClass.disable_nagle_algorithm = True
        api.batch = True
        if args.search:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory(dir="/tmp"))) if args.rust else None
            names, expected = search_fixture(api, root)
            server = None
            if root:
                server = stack.enter_context(closing(GitHttpServer(root / "remote", root / "git.jsonl")))
            run, fixture = search_trial, (names, expected, server)
        else:
            rng = random.Random(6536)
            fixture = {f"{group}-{i}": rng.randbytes(size << 20)
                       for group, count, size in GROUPS for i in range(count)}
            api.add(REPO, fixture)
            run = trial
        for number in range(1, args.rounds + 1):
            for label, binary in binaries if number % 2 else reversed(binaries):
                rows.extend(run(binary, label, number, api, fixture))
    print(json.dumps({"binaries": hashes, "medians": summarize(rows), "trials": rows}, indent=2))


if __name__ == "__main__":
    main()
