"""Time real Linux FUSE search commands against one loopback Git repository.

    python3 -B blood/tests/search.py --blood blood/ghfs [--rust /path/to/ghfs-0.2.2]

By default each workload starts with an empty cache. A second invocation uses
a different pattern on the same mount. Full grep repeats on a fresh mount with
the same disk cache. Each timer includes command startup and output collection.
Check all results against the original working tree outside the timed interval.
Memory, disk blocks and requests include background prefetch after the command.
--delay-ms adds fixed latency to each HTTP reply. --mbps optionally paces
the combined response bodies from all endpoints. Body counts exclude headers.
--rg-threads controls the ripgrep worker count for all search and listing steps.
Workloads ending in -default use ripgrep's normal ignore discovery. Other
ripgrep workloads disable these lookups. Ripgrep skips hidden paths in
search results, but default rg also reads the root .gitignore when present.
cat verifies the exact bytes of one file. The single workload searches it.

--many-dirs spreads the same 512 synthetic files across 128 four-file
subtrees. Recursive walks then visit 273 directories including packages itself.

--session runs a representative synthetic workflow on one fresh mount. List a
directory and all visible paths, search one file and four named files, search *.rs
with rg, then search the whole tree with grep and again with default rg.
Total time sums command times. Only the final sample waits for background
work and counts requests, unused objects and duplicates across the sequence.
--focused-session instead lists files with the default ignore rules, searches
one extension twice with different patterns and reads one named file in between.

--ghfs-source uses the tracked src/, tests/, Cargo files and README bytes from
ghfs v0.2.2 in the local Git object database. --ghfs-tree uses the entire
archive, including docs, .gitignore and hidden directories. Both fixtures
recreate the files with regular permissions in a separate Git repository.
--libgit2 ARCHIVE uses libgit2 1.8.1 src/ and include/ from the libgit2-sys
crate supplied on disk. Filtered workloads select *.c in
that fixture and *.rs elsewhere. No benchmark fetches a remote repository.
--after-ttl waits 5.1 seconds outside the timer before one more query on the
same mount. This expires FUSE's default-branch entry and attribute lifetimes
in Blood (1 s) and Rust (5 s). Rust can cache deeper immutable entries for an
hour. Both mounts can retain kernel file pages and daemon ref caches for longer
than this pause. Each column has its own median.
--no-rest selects Git-only metadata in Blood. Rust already uses Git.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import random
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

from compare import REPO, ResponseMeter, commit_fixture, delay_online, memory, session, settled, summarize
from git_http import GitHttpServer
from origin import Origin, object_id
from parallel import traffic

PACKAGES = ("auth", "cache", "client", "codec", "config", "parser", "server", "storage")
DIRECTORY = "packages/auth/src"
RIPGREP = ("files", "files-default", "rg", "rg-filtered", "rg-default", "rg-filtered-default")
WORKLOADS = ("ls", "find", "cat", "single", "targeted", "irregular", "filtered", "full", *RIPGREP)
METADATA = ("ls", "find", "files", "files-default")
PATTERNS = {"cold": "field_05", "warm": "field_47", "after-ttl": "field_26", "remount": "field_58",
            "memory": "field_63"}
IDLE_SECONDS = 5.1
SOURCE_COMMIT = "56db6bef796999ff3ca4c58e14bafd5a33c95e69"
SOURCE_PATTERNS = {"cold": "prefetch", "warm": "read_blob", "after-ttl": "RemoteRefs", "remount": "fetch_dir_blobs"}
LIBGIT2_CRATE = "libgit2-sys-0.17.0+1.8.1"
LIBGIT2_SHA256 = "10472326a8a6477c3c20a64547b0059e4b0d086869eee31e6d7da728a8eb7224"
LIBGIT2_PATTERNS = {"cold": "git_repository_open", "warm": "git_repository_free",
                    "after-ttl": "git_repository_head", "remount": "git_repository_init"}
FILE_BYTES = 4096
# The second field selects an existing query pattern. All steps share one mount.
SESSION = (("ls", "cold"), ("files", "cold"), ("single", "cold"), ("irregular", "warm"),
           ("rg-filtered", "cold"), ("full", "warm"), ("rg-default", "remount"))
FOCUSED_SESSION = (("files-default", "cold"), ("rg-filtered-default", "cold"), ("cat", "warm"),
                   ("rg-filtered-default", "warm"))


def step_name(task, phase, steps):
    """Keep per-command measurements distinct for repeated searches."""
    return f"{phase}-{task}" if sum(w == task for w, _ in steps) > 1 else task


def ghfs_sources(whole=False):
    """Read a fixed set of tracked files without consulting the working tree."""
    paths = () if whole else ("--", "src", "tests", "Cargo.toml", "Cargo.lock", "README.md")
    archive = subprocess.check_output(
        ["git", "--no-replace-objects", "-C", Path(__file__).resolve().parents[2], "archive",
         "--format=tar", SOURCE_COMMIT, *paths],
        env=dict(PATH=os.environ["PATH"], GIT_NO_LAZY_FETCH="1", GIT_TERMINAL_PROMPT="0"),
    )
    with tarfile.open(fileobj=io.BytesIO(archive)) as source:
        return {entry.name: source.extractfile(entry).read() for entry in source if entry.isfile()}


def libgit2_sources(archive):
    """Verify the supplied crate against the SHA-256 pinned in ghfs v0.2.2."""
    data = archive.read_bytes()
    if hashlib.sha256(data).hexdigest() != LIBGIT2_SHA256:
        raise ValueError(f"expected the pinned archive for {LIBGIT2_CRATE}")
    prefix = f"{LIBGIT2_CRATE}/libgit2/"
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as source:
        return {entry.name.removeprefix(prefix): source.extractfile(entry).read()
                for entry in source if entry.isfile() and entry.name.startswith((prefix + "src/", prefix + "include/"))}


def sources(many_dirs=False):
    """Disperse each suffix randomly so filtering does not imply a fixed stride."""
    rng = random.Random(7319)
    prefixes = ("adapter", "client", "config", "event", "file", "http", "session", "token")
    suffixes = ("cache", "factory", "handler", "index", "loader", "manager", "parser", "store")
    stems = [f"{prefix}_{suffix}" for prefix in prefixes for suffix in suffixes]
    files = {}
    for package in PACKAGES:
        extensions = ["rs", "c", "h", "py", "js", "ts", "go", "cc"] * 8
        rng.shuffle(extensions)
        for index, (stem, extension) in enumerate(zip(stems, extensions)):
            lines = [f'const field_{i:02} = "{rng.randbytes(16).hex()}";' for i in range(64)]
            data = b"".join(line.encode().ljust(63) + b"\n" for line in lines)
            assert len(data) == FILE_BYTES
            folder = f"crate{index // 4:02}/lib/" if many_dirs else ""
            files[f"packages/{package}/src/{folder}{stem}.{extension}"] = data
    return files


def selection(files, source):
    names = sorted(files)
    # Even --no-ignore skips hidden paths. The archived .gitignore names
    # only /target, which contains no tracked files.
    visible = [name for name in names if not name.startswith(".") and "/." not in name]
    suffix = ".c" if source == "libgit2" else ".rs"
    selected = [name for name in names if name.endswith(suffix)]
    if source == "libgit2":
        listing = sorted({name.split("/")[1] for name in names if name.startswith("src/")})
        single = ["src/libgit2/repository.c"]
        targeted = [name for name in selected if Path(name).parent == Path("src/libgit2")]
        irregular = ["src/README.md", "src/libgit2/repository.c", "src/libgit2/clone.c", "include/git2/clone.h"]
    elif source:
        listing = sorted({name.split("/")[1] for name in names if name.startswith("src/")})
        single = ["src/repos.rs"]
        targeted = [name for name in selected if Path(name).parent == Path("src")]
        irregular = ["Cargo.toml", "src/repos.rs", "README.md", "tests/e2e_mount.py"]
    else:
        listing = [name for name in names if name.startswith(DIRECTORY + "/")]
        single = listing[2:3]
        targeted = listing[::8]
        irregular = []
        for index in (2, 7, 19, 57):
            used = {Path(name).suffix for name in irregular}
            irregular.append(next(name for name in listing[index:] if Path(name).suffix not in used))
        listing = sorted({name.removeprefix(DIRECTORY + "/").split("/")[0] for name in listing})
    visible_selected = [name for name in visible if name.endswith(suffix)]
    return {
        "ls": listing, "find": names, "files": visible, "files-default": visible,
        "single": single, "cat": single,
        "targeted": targeted, "irregular": irregular,
        "filtered": selected, "rg-filtered": visible_selected, "rg-filtered-default": visible_selected,
        "full": names, "rg": visible, "rg-default": visible,
    }


def command(repo, workload, names, pattern, source, rg_threads=4):
    tree = repo if source else repo / "packages"
    glob = "*.c" if source == "libgit2" else "*.rs"
    if workload == "ls":
        return ["ls", "-1", "--color=never", repo / ("src" if source else DIRECTORY)]
    if workload == "find":
        return ["find", tree, "-type", "f"]
    if workload == "cat":
        return ["cat", repo / names[0]]
    if workload in RIPGREP:
        rg = ["rg", "--no-config", "--color", "never", "-j", str(rg_threads)]
        if not workload.endswith("-default"):
            rg.append("--no-ignore")
        if workload.startswith("files"):
            return [*rg, "--files", tree]
        if workload.startswith("rg-filtered"):
            rg.extend(["-g", glob])
        return [*rg, "--no-heading", "-nHF", pattern, tree]
    if workload in ("filtered", "full"):
        include = [f"--include={glob}"] if workload == "filtered" else []
        return ["grep", "-rnHF", *include, pattern, tree]
    return ["grep", "-nHF", pattern, *(repo / name for name in names)]


def probe(repo, workload, names, phase, source, rg_threads=4):
    patterns = LIBGIT2_PATTERNS if source == "libgit2" else SOURCE_PATTERNS if source else PATTERNS
    args = command(repo, workload, names, patterns[phase], source, rg_threads)
    env = dict(PATH=os.environ["PATH"], LC_ALL="C")
    start = time.perf_counter_ns()
    output = subprocess.check_output(args, env=env, timeout=180)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if workload == "cat":
        return elapsed, output
    prefix = os.fsencode(repo) + b"/"
    lines = sorted(line.removeprefix(prefix) for line in output.splitlines())
    # Real source files can have zero or many matching lines. Verify the
    # entire output against the working tree, and count all files searched.
    if (not source or workload in METADATA) and len(lines) != len(names):
        raise AssertionError(f"{workload} returned {len(lines)} lines for {len(names)} files")
    return elapsed, lines


def search_traffic(calls, requests, head, ids, read, cold):
    # rg walks parents above the repository. A lookup of <owner>/.ignore can
    # trigger a separate repo resolution, even though that file doesn't exist.
    owner = REPO.split("/")[0]
    siblings = tuple(f"/{owner}/{name}" for name in (".ignore", ".rgignore", ".gitignore", ".git"))
    other = tuple("/repos" + name + "/" for name in siblings)
    project = [call for call in calls if not call[1].startswith(other)]
    stats = traffic(project, requests, head, ids, read, cold=cold)
    extra = len(calls) - len(project)
    stats["rest"] += extra
    stats["http"] += extra
    stats["ignore_http"] = extra + sum(req["path"].startswith(siblings) for req in requests)
    return stats


def trial(root, binary, impl, number, api, server, head, ids, workload, names, expected, source, queries,
          rg_threads=4, meter=None):
    rows = []

    # Count traffic during startup too, including Rust's HEAD refresh on remount.
    def run(steps):
        start_api, start_git = len(api.calls), len(server.snapshot())
        previous = meter.sample() if meter else {}
        with session(binary, impl, root, api, server.url) as (pid, repo, cache, initial):
            for label, commands in steps:
                read = set()
                timings = {}
                for task, phase in commands:
                    if phase == "after-ttl":
                        time.sleep(IDLE_SECONDS)
                    ms, actual = probe(repo, task, names[task], phase, source, rg_threads)
                    if actual != expected[task, phase]:
                        raise AssertionError(f"wrong output for {impl} {phase} {task}")
                    timings[f"{step_name(task, phase, commands)}_ms"] = ms
                    if task not in METADATA:
                        read.update(names[task])
                    if task.endswith("-default") and ".gitignore" in ids:
                        read.add(".gitignore")
                allocated, logical, files = settled(cache, server)
                requests = server.snapshot()
                calls = api.calls[start_api:]
                transfers = search_traffic(calls, requests[start_git:], head, ids, read, cold=not rows)
                if meter:
                    totals = meter.sample()
                    transfers.update({k: value - previous[k] for k, value in totals.items()})
                    previous = totals
                start_api += len(calls)
                start_git = len(requests)
                rows.append(dict(
                    trial=number, impl=impl, phase=label, ms=sum(timings.values()), **memory(pid),
                    initial_rss_kib=initial["rss_kib"], allocated_bytes=allocated,
                    file_bytes=logical, files=files, **transfers, **(timings if label == "session" else {}),
                ))

    if workload == "session":
        run([("session", queries)])
    else:
        steps = [(f"{phase}-{task}", [(task, phase)]) for task, phase in queries]
        if workload == "full":
            run(steps[:-1])
            run(steps[-1:])
        else:
            run(steps)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rust", type=Path, help="legacy Rust release binary")
    parser.add_argument("--before", type=Path, help="older Blood release binary")
    parser.add_argument("--blood", type=Path, required=True, help="Blood release binary")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--delay-ms", type=int, default=20)
    parser.add_argument("--mbps", type=int, default=0, help="shared response megabits/s, 0 for unlimited")
    parser.add_argument("--rg-threads", type=int, default=4, help="ripgrep worker count, default 4")
    parser.add_argument("--no-rest", action="store_true", help="run Blood with GHFS_NO_REST=1")
    fixture = parser.add_mutually_exclusive_group()
    fixture.add_argument("--many-dirs", action="store_true", help="group the same files into 128 small subtrees")
    fixture.add_argument("--ghfs-source", action="store_true", help="use the ghfs v0.2.2 source subset")
    fixture.add_argument("--ghfs-tree", action="store_true", help="use all tracked ghfs v0.2.2 files")
    fixture.add_argument("--libgit2", type=Path, metavar="ARCHIVE", help=f"use the local {LIBGIT2_CRATE}.crate")
    parser.add_argument("--after-ttl", action="store_true", help=f"also repeat after {IDLE_SECONDS} seconds idle")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--workload", action="append", choices=WORKLOADS, help="repeatable")
    mode.add_argument("--session", action="store_true", help="run the shared-cache search workflow")
    mode.add_argument("--focused-session", action="store_true", help="list, filtered search, read, filtered search again")
    parser.add_argument("--json", action="store_true", help="include individual trials and binary hashes")
    args = parser.parse_args()
    if not sys.platform.startswith("linux") or args.rounds < 1 or not 0 <= args.delay_ms <= 100:
        parser.error("requires Linux FUSE, at least one round and a delay between 0 and 100 ms")
    if not 1 <= args.rg_threads <= 64:
        parser.error("--rg-threads requires a worker count between 1 and 64")
    if args.mbps < 0:
        parser.error("--mbps must be nonnegative")
    workloads = list(dict.fromkeys(args.workload or WORKLOADS))
    if not shutil.which("rg") and set(RIPGREP).intersection(workloads):
        if args.workload or args.session or args.focused_session:
            parser.error("install ripgrep for the requested workload")
        print("Skipping ripgrep workloads because rg is missing", file=sys.stderr)
        workloads = [workload for workload in workloads if workload not in RIPGREP]
    binaries = {
        impl: path.resolve(strict=True) for impl, path in
        (("rust", args.rust), ("before", args.before), ("blood", args.blood)) if path
    }
    hashes = {impl: hashlib.sha256(path.read_bytes()).hexdigest() for impl, path in binaries.items()}
    rows = []
    with tempfile.TemporaryDirectory(prefix="ghfs-search-", dir="/tmp") as temp, Origin() as api:
        root = Path(temp)
        api.server.RequestHandlerClass.disable_nagle_algorithm = True
        if args.no_rest:
            api.env["GHFS_NO_REST"] = "1"
        source = "libgit2" if args.libgit2 else "ghfs-tree" if args.ghfs_tree else "ghfs-source" if args.ghfs_source else None
        if args.libgit2:
            files = libgit2_sources(args.libgit2)
        else:
            files = ghfs_sources(args.ghfs_tree) if source else sources(args.many_dirs)
        names = selection(files, source)
        ids = {name: object_id("blob", body) for name, body in files.items()}
        if not args.libgit2:
            assert len(set(ids.values())) == len(files)
        head, remote = commit_fixture(root, api, files)
        if source:
            # Full-repo grep and find must see exactly what the mount exports.
            (root / "work" / ".git").rename(root / "work.git")
        if args.session or args.focused_session:
            queries = {"session": list(FOCUSED_SESSION if args.focused_session else SESSION)}
            if args.after_ttl:
                queries["session"].append(("rg-filtered-default" if args.focused_session else "rg", "after-ttl"))
        else:
            phases = ("cold", "warm", "after-ttl") if args.after_ttl else ("cold", "warm")
            queries = {w: [(w, phase) for phase in phases] for w in workloads}
            if "full" in queries:
                queries["full"].append(("full", "remount"))
        steps = queries.get("session", [])
        step_names = [step_name(task, phase, steps) for task, phase in steps]
        expected = {
            (workload, phase): probe(root / "work", workload, names[workload], phase, source, args.rg_threads)[1]
            for steps in queries.values() for workload, phase in steps
        }
        server = GitHttpServer(remote, root / "git.jsonl")
        try:
            if args.delay_ms:
                delay_online(api, server, args.delay_ms)
            meter = ResponseMeter(api, server, args.mbps)
            order = list(binaries)
            for number in range(1, args.rounds + 1):
                for workload, steps in queries.items():
                    for impl in order:
                        run = root / f"{number}-{workload}-{impl}"
                        result = trial(run, binaries[impl], impl, number, api, server, head, ids,
                                       workload, names, expected, source, steps, args.rg_threads, meter)
                        if args.no_rest and any(row["rest"] for row in result):
                            raise AssertionError("Git-only metadata contacted the REST API")
                        rows.extend(result)
                        timings = " ".join(f"{row['phase']}={row['ms']:.2f}ms" for row in result)
                        print(f"Round {number} {impl} {timings}", file=sys.stderr, flush=True)
                order = order[1:] + order[:1]
        finally:
            server.close()
    medians = summarize(rows)
    if args.json:
        print(json.dumps({
            "commit": head, "binaries": hashes, "rounds": args.rounds, "delay_ms": args.delay_ms, "mbps": args.mbps,
            "fixture": source or ("many-dirs" if args.many_dirs else "synthetic"),
            "source_commit": SOURCE_COMMIT if args.ghfs_source or args.ghfs_tree else None,
            "crate_sha256": LIBGIT2_SHA256 if args.libgit2 else None, "after_ttl": args.after_ttl,
            "unique_blobs": len(set(ids.values())),
            "no_rest": args.no_rest,
            "idle_seconds": IDLE_SECONDS if args.after_ttl else None,
            "session_steps": step_names or None,
            "rg_threads": args.rg_threads, "file_count": len(files), "file_bytes": None if source else FILE_BYTES,
            "visible_file_count": len(names["files"]),
            "input_bytes": sum(map(len, files.values())), "medians": medians, "trials": rows,
        }, indent=2))
        return
    print(f"Commit {head}, median of {args.rounds} trials, {args.delay_ms} ms extra per online reply, rg -j{args.rg_threads}")
    print("Phase               Build          ms   HTTP  REST   Raw   Git Ignore  Read  Requested  Dups  Unused  Disk KiB  RSS KiB  Body KiB")
    for row in medians:
        print(f"{row['phase']:19} {row['impl']:7} {row['ms']:9.2f} {row['http']:6g} "
              f"{row['rest']:5g} {row['raw']:5g} {row['git']:5g} {row['ignore_http']:6g} "
              f"{row['read']:5g} {row['requested']:10g} "
              f"{row['duplicates']:5g} {row['unused']:7g} {row['allocated_bytes']/1024:9.1f} {row['rss_kib']:8g} "
              f"{row['response_bytes']/1024:9.1f}")
        if step_names:
            print("  " + "  ".join(f"{task}={row[task + '_ms']:.2f}ms" for task in step_names))
    print("Requested counts all blob requests. Dups counts repeated IDs. Unused counts distinct IDs never read.")
    print("Ignore counts requests for parent ignore paths already included in the HTTP totals.")


if __name__ == "__main__":
    main()
