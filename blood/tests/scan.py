"""Check lazy individual reads and adaptive Git blob batches on a scratch mount."""

import argparse
import os
import random
import shutil
import subprocess
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import partial
from pathlib import Path

from mount import mount, mounted, unmount
from origin import Origin, object_id, pack_response, packet
from system import Client

REPO = "owner/scan"
KIB = 1024


class ScanOrigin(Origin):
    corrupt = False

    def respond(self, method, path, headers, body):
        code, data, fields = super().respond(method, path, headers, body)
        if self.corrupt and code == 200 and method == "POST" and body.startswith(packet("command=fetch")):
            # Leave framing, checksum, object count and file lengths valid.
            # Only the last object's ID is wrong. No earlier object may leak into the cache.
            repo, wants = self.batches[-1]
            blobs = [self.blobs[repo, oid] for oid in reversed(wants)]
            blobs[-1] = b"!" + blobs[-1][1:]
            data = pack_response(blobs)
        return code, data, fields


def exercise(binary, root, origin):
    point = root / "mnt"
    point.mkdir()
    repo = point / REPO
    env = dict(origin.env, GHFS_HEAD_TTL="7200", GHFS_CACHE_DIR=str(root / "cache"), PATH=os.environ["PATH"])
    files = {}
    for folder, count, size in (
        ("src", 128, 32 * KIB),
        ("reverse", 128, 32 * KIB),
        ("partial", 512, 4096),
        ("scattered", 1024, 128),
        ("random", 96, 64),
        ("large", 8, 64 * KIB + 1),
        ("bad", 48, 256),
    ):
        for i in range(count):
            name = f"{folder}/{i:03}"
            files[name] = name.encode().ljust(size, b"\0")
    broad = [f"pkg/{i:03}/source" for i in range(96)]
    for path in broad:
        files[path] = path.encode()
        files[path + "-unread"] = (path + "-unread").encode()
    files["src/alias"] = files["src/041"]
    files["src/large"] = b"L" * (64 * KIB + 1)
    # A mixed scan can include larger files with a recently read suffix
    # only after consuming a window. The first, fifth, unrelated and
    # oversized neighbors must remain untouched.
    extended = []
    sizes = {7: 70, 34: 65, 35: 65, 36: 128, 37: 129, 38: 66, 39: 67, 40: 68}
    for i in range(136):
        suffix = "zip" if i == 34 else "rs" if i % 2 else "ts"
        name = f"extended/{i:03}.{suffix}"
        files[name] = name.encode().ljust(sizes.get(i, 1) * KIB)
        extended.append(name)
    grep_names = []
    for i in range(48):
        name = f"grep/{i:03}.txt"
        line = f"needle line {i}" if i % 3 == 0 else f"quiet line {i}"
        files[name] = (line + "\n").encode()
        grep_names.append(name)
    origin.batch = True
    head = origin.add(REPO, files)
    raw_prefix = f"/{REPO}/{head}/"
    sequential = [f"src/{i:03}" for i in range(128)]
    reverse = [f"reverse/{i:03}" for i in reversed(range(128))]
    unrelated = [f"random/{i:03}" for i in (2, 73, 24, 55, 90)] + [f"large/{i:03}" for i in range(5)]
    malformed = [f"bad/{i:03}" for i in range(48)]

    def raw_calls():
        paths = [path for _, path, _ in origin.calls]
        assert not any("/git/blobs/" in path for path in paths), paths
        return [path[len(raw_prefix) :] for path in paths if path.startswith(raw_prefix)]

    def read(names):
        for name in names:
            assert (repo / name).read_bytes() == files[name], name

    with mount(binary, point, env):
        assert len(os.listdir(repo / "src")) == 130
        assert not origin.batches and not raw_calls()
        read(unrelated)
        assert not origin.batches and raw_calls() == unrelated, origin.calls
        # The first file is read alone. The second adjacent file establishes
        # a grep-like scan and batches the remaining neighbors.
        origin.calls.clear()
        started = time.monotonic()
        read(sequential[:2])
        assert [len(batch) for _, batch in origin.batches] == [32], origin.batches
        assert raw_calls() == sequential[:1], origin.calls
        read(sequential[2:] + ["src/alias"])
        elapsed = time.monotonic() - started
        assert raw_calls() == sequential[:1], raw_calls()
        def check_batches(names, expected):
            assert [len(batch) for _, batch in origin.batches] == expected, origin.batches
            requested = Counter()
            for i, (key, wants) in enumerate(origin.batches):
                assert key == REPO and 1 <= len(wants) <= (96 if i else 32)
                assert sum(len(origin.blobs[key, oid]) for oid in wants) <= (3 if i else 1) << 20
                requested.update(wants)
            assert requested == Counter(object_id("blob", files[name]) for name in names[1:]), requested

        check_batches(sequential, [32, 64, 31])
        print(f"Read 128 files in {elapsed:.3f}s with 1 raw download and {len(origin.batches)} Git batches.")
        origin.calls.clear()
        origin.batches.clear()
        assert len(os.listdir(repo / "reverse")) == 128
        read(reverse)
        assert raw_calls() == reverse[:1], raw_calls()
        check_batches(reverse, [32, 95])

        origin.calls.clear()
        origin.batches.clear()
        assert len(os.listdir(repo / "extended")) == len(extended)
        read(extended[:2])
        first = extended[:7] + extended[8:33]
        assert raw_calls() == first[:1]
        check_batches(first, [31])
        read(first[2:] + extended[33:34])
        second = [extended[i] for i in range(33, 97) if i not in (34, 37, 40)]
        check_batches(first + second, [31, 61])
        read(second)
        assert raw_calls() == first[:1]

        # Recursive grep enumerates first, then opens every small file in
        # directory order. The listing gate lets the first adjacent pair
        # establish a scan without changing two unrelated direct reads.
        origin.calls.clear()
        origin.batches.clear()
        grep_dir = repo / "grep"
        assert len(os.listdir(grep_dir)) == len(grep_names)
        grep = subprocess.run(
            ["grep", "-R", "-n", "-h", "needle", str(grep_dir)],
            check=True, capture_output=True, text=True,
        )
        expected = "".join(
            f"1:needle line {i}\n" for i in range(len(grep_names)) if i % 3 == 0
        )
        assert grep.stdout == expected, grep.stdout
        assert grep.stderr == "", grep.stderr
        assert raw_calls() == grep_names[:1], raw_calls()
        requested = Counter()
        for key, wants in origin.batches:
            assert key == REPO and 2 <= len(wants) <= 96
            requested.update(wants)
        assert requested == Counter(
            object_id("blob", files[name]) for name in grep_names[1:]
        ), requested
        print(f"Recursive grep read {len(grep_names)} files with 1 raw download. "
              f"Git batches: {len(origin.batches)}.")
        origin.calls.clear()
        origin.batches.clear()
        # Stopping after a partial walk should not prefetch to the end of
        # this large directory. The last batch grows only after further use.
        partial = [f"partial/{i:03}" for i in range(512)]
        read(partial[:64])
        assert raw_calls() == partial[:2]
        assert [len(batch) for _, batch in origin.batches] == [32, 64]
        read(partial[64:128])
        assert [len(batch) for _, batch in origin.batches] == [32, 64, 96]
        assert len({oid for _, batch in origin.batches for oid in batch}) == 192

        # Neither sparse positions nor first reads in separate directories
        # can establish a scan. Only requested files may share a transfer.
        scattered = [f"scattered/{i:03}" for i in range(0, 992, 8)]
        random.Random(23).shuffle(scattered)
        for label, paths in (("Scattered reads", scattered), ("First reads across directories", broad)):
            origin.calls.clear()
            origin.batches.clear()
            origin.delay = 0.015
            try:
                read(paths[:3])
                assert raw_calls() == paths[:3] and not origin.batches
                with ThreadPoolExecutor(8) as pool:
                    # Under emulation, pathname lookups can serialize an
                    # entire wave. Start with three waves of open descriptors
                    # so the workers actually issue overlapping READs. Also
                    # exercise the normal cold open/read/close path below.
                    ready, cold = paths[3:27], paths[27:]
                    with ExitStack() as stack:
                        handles = [stack.enter_context((repo / n).open("rb")) for n in ready]
                        assert raw_calls() == paths[:3] and not origin.batches
                        assert list(pool.map(lambda f: f.read(), handles)) == [files[n] for n in ready]
                    assert list(pool.map(Path.read_bytes, (repo / n for n in cold))) == [files[n] for n in cold]
            finally:
                origin.delay = 0
            wanted = Counter(object_id("blob", files[path]) for path in raw_calls())
            for key, wants in origin.batches:
                assert key == REPO and 2 <= len(wants) <= 8
                wanted.update(wants)
            assert wanted == Counter(object_id("blob", files[n]) for n in paths)
            if os.uname().sysname == "Linux":
                assert origin.batches, f"{label} never shared a Git request"
            print(f"{label} used {len(raw_calls())} raw and {len(origin.batches)} Git requests "
                  f"for {len(paths)} files, without extras.")

    # A fresh online mount cannot use old kernel pages or process-local state.
    origin.calls.clear()
    origin.batches.clear()
    with mount(binary, point, env):
        read(unrelated + sequential + reverse + ["src/alias"])
        assert not origin.calls, origin.calls
        origin.corrupt = True
        read(malformed)
        assert len(origin.batches) == 1, [len(batch) for _, batch in origin.batches]
        assert raw_calls() == malformed, raw_calls()

    origin.calls.clear()
    with mount(binary, point, env, "--offline"):
        read(malformed + sequential + second)
        assert not origin.calls, origin.calls
    print("Sparse and large reads stayed lazy. Remounts and fallback after one corrupt batch passed.")


def search_patterns(binary, root):
    """Verify selected files, unused wants, and demand after a short walk."""
    point = root / "mnt"
    repo = point / REPO
    paths = []
    rust = []
    for folder, indexes in (
        ("one", (0, 1, 7, 11, 21, 38, 40, 52, 65)),
        ("two", (7, 12, 19, 22, 26, 40, 52, 53, 59)),
        ("three", (3, 7, 17, 23, 25, 32, 58, 59, 63)),
    ):
        for i in range(72):
            name = f"project/{folder}/f{i:02}." + ("rs" if i in indexes else "js")
            paths.append(name)
            if i in indexes:
                rust.append(name)
    reverse = [f"back/{i:03}." + ("py" if i % 17 in (0, 3, 14) else "txt") for i in range(260)]
    paths.extend(reverse)
    reverse = [name for name in reversed(reverse) if name.endswith(".py")]
    tests = []
    for i, extension in enumerate(("go", "ts", "rb", "py", "go", "js", "rs", "cc")):
        tests.append(f"checks/mod{i}_test.{extension}")
        paths.append(tests[-1])
        paths.extend(f"checks/mod{i}_helper{j}.{extension}" for j in range(i + 1))
    for folder in ("sparse", "partial", "after"):
        paths.extend(f"{folder}/{i:03}.py" for i in range(80))
    paths.extend(f"other/{i:03}.rs" for i in range(80))
    walks = {}
    for case in ("scoped", "ignored", "skipped", "peer", "expired", "restart"):
        walks[case] = [[f"{case}/{folder}/{i}.rs" for i in range(5)] for folder in "abc"]
        for names in walks[case]:
            paths.extend(names)
    branches = {}
    for case in ("descend", "jump", "short", "suffix", "changed"):
        parent = [f"{case}/{name}" for name in ("a.rs", "b.py", "c.ts", "d.go", "z.md")]
        child = [f"{case}/lib/{i}.rs" for i in range(6)]
        if case in ("suffix", "changed"):
            parent = [f"{case}/{name}.rs" for name in "abcdz"]
            paths.extend((f"{case}/lib/x.ts", f"{case}/sibling/x.rs"))
            if case == "changed":
                child[0] = f"{case}/lib/0.ts"
        branches[case] = parent, child
        paths.extend(parent + child)
    shared = {}
    for case in ("team", "hole", "prelisted", "turn", "new-reader", "new-root"):
        # Span both words in the 96-position mask. The first two suffixes
        # are unrelated, so the pack represents an unfiltered scan.
        names = [[f"{case}/{folder}/{i:02}." + ("py" if i % 2 else "rs")
                  for i in range(72)] for folder in "abc"]
        shared[case] = names
        for group in names:
            paths.extend(group)
    # A large search root can contain many small, self-contained subtrees.
    nested = [[f"nested/src/part{i:02}/lib/{name}" for name in ("a.rs", "b.py", "c.ts", "d.go")]
              for i in range(16)]
    other = [f"nested/other/{i}.rs" for i in range(4)]
    paths.extend(n for group in nested for n in group)
    paths.extend(other + ["nested/src/part15/lib/.ignore", "nested/src/.hidden/file"])
    paths.extend(f"nested/unrelated/{i}.rs" for i in range(100))
    paths.extend(("scoped/.hidden/file.rs", "scoped/c/.hidden.rs", "scoped/c/extra.js", "ignored/.gitignore"))
    paths.extend(f"scoped/wide/{i}.rs" for i in range(97))
    paths.append("scoped/wide/nested/file.rs")
    leaves = {}
    for case in ("filter", "bytes", "same-name", "same-stem", "prefix", "prelist", "peer", "unread",
                 "relist", "revisit", "restart", "other-parent"):
        names = leaves[case] = []
        for i in range(12):
            stem = {"same-name": "main", "same-stem": f"f{i}_test", "prefix": f"test_{i}"}.get(case, f"f{i}")
            index = 0 if (case == "relist" and i < 3) or (case == "revisit" and i == 2) else i
            parent = ""
            if case in ("restart", "other-parent"):
                parent = "other/" if case == "other-parent" and i >= 2 else "src/"
            folder = f"leaf-{case}/{parent}d{index:02}"
            names.append(f"{folder}/{stem}.rs")
            paths.extend((names[-1], f"{folder}/m.py"))
    paths.extend(("leaf-filter/other.rs", "leaf-filter/.hidden/file.rs", "leaf-filter/a/file.rs",
                  "leaf-filter/b/.ignore", "leaf-filter/b/file.rs", "leaf-unread/d02/second.rs"))
    paths.extend(f"leaf-filter/c/{i}.rs" for i in range(9))
    partial = [f"warm/{i:02}.py" for i in range(64)]
    paths.extend(partial)
    wide = {}
    for case in ("pair", "single", "short", "prelisted", "relisted", "restarted", "expired", "inside", "hidden"):
        deep = f"spread-{case}"
        prev = [f"{deep}/small/{i:02}.py" for i in range(24)]
        dot = "." if case == "hidden" else ""
        pair = [f"{deep}/wide/{dot}{i:03}.{ext}" for i in range(72) for ext in ("c", "h")]
        wide[deep] = case, prev, pair
        paths.extend(prev + pair + [f"{deep}/wide/z.js"])
    files = {name: f"sample {name}\n".encode() for name in paths}
    tiny_folders = [[f"walk/{folder}/{i:02}.go" for i in range(64)] for folder in "abcdefg"]
    for folder in tiny_folders:
        for name in folder:
            files[name] = name.encode().ljust(4096)
    for name in leaves["bytes"]:
        files[name] = name.encode().ljust(64 * KIB)
    files["leaf-filter/.ignore"] = b"a/\n"
    files["leaf-unread/.ignore"] = b"d02/second.rs\n"
    files["scoped/c/large.rs"] = b"L" * (64 * KIB + 1)
    files["ignored/.gitignore"] = b"c/\n"
    with Origin() as origin:
        origin.batch = True
        origin.server.RequestHandlerClass.disable_nagle_algorithm = True
        head = origin.add(REPO, files)
        client = Client(binary, root / "patterns", origin)
        env = dict(client.env, GHFS_HEAD_TTL="7200", PATH=os.environ["PATH"])

        def read(names):
            for name in names:
                assert (repo / name).read_bytes() == files[name], name

        def verify(names, max_group=96):
            prefix = f"/{REPO}/{head}/"
            raw = [path[len(prefix):] for _, path, _ in origin.calls if path.startswith(prefix)]
            assert not any(method == "HEAD" or "/git/blobs/" in path for method, path, _ in origin.calls)
            wanted = Counter(object_id("blob", files[name]) for name in raw)
            for key, batch in origin.batches:
                assert key == REPO and 2 <= len(batch) <= max_group
                if len(batch) > 96:
                    assert sum(len(origin.blobs[key, oid]) for oid in batch) <= 1 << 20
                wanted.update(batch)
            expected = Counter(object_id("blob", files[name]) for name in names)
            assert wanted == expected, (raw, wanted - expected, expected - wanted)
            counts = len(raw), len(origin.batches)
            origin.calls.clear()
            origin.batches.clear()
            return counts

        with mount(binary, point, env):
            # grep performs its own listing. Include adjacent matches before
            # a gap and a directory whose first eligible file is not index 0.
            args = ["grep", "-rhF", "--include=*.rs", "sample", str(repo / "project")]
            lines = subprocess.check_output(args, timeout=30).splitlines(keepends=True)
            assert sorted(lines) == sorted(files[name] for name in rust)
            raw, groups = verify(rust)
            # A completed walk on FUSE can combine the last two folders.
            # NFS needs a second completed folder first.
            assert 1 <= raw <= 3 and 2 <= groups <= 3, (raw, groups)
            read(rust)
            assert not origin.calls, origin.calls
            # A different process did the grep. Its completed window must
            # not start a batch for another reader of the same extension.
            assert len(os.listdir(repo / "other")) == 80
            read(["other/000.rs"])
            assert verify(["other/000.rs"]) == (1, 0)
            assert len(os.listdir(repo / "back")) == 260
            read(reverse)
            raw, groups = verify(reverse)
            assert raw <= 2 and 2 <= groups <= 4, (raw, groups)

            # Unlisted, explicitly named files need three real reads.
            read(tests)
            assert verify(tests) == (2, 1)
            sparse = [f"sparse/{i:03}.py" for i in range(0, 80, 7)]
            assert len(os.listdir(repo / "sparse")) == 80
            read(sparse)
            assert verify(sparse) == (len(sparse), 0)
            assert len(os.listdir(repo / "partial")) == 80
            read(["partial/000.py", "partial/001.py"])
            assert len(origin.batches) == 1
            origin.calls.clear()
            origin.batches.clear()
            # Fetching a pack without consuming it cannot start another.
            assert len(os.listdir(repo / "after")) == 80
            read(["after/000.py"])
            assert verify(["after/000.py"]) == (1, 0)

            # Only FUSE can associate a recursive walk with a specific reader.
            # Inspect the exact wants after the first read in the second folder.
            if os.uname().sysname == "Linux":
                # Earlier queries leave holes in a subsequent scan. The
                # kernel can serve those pages without issuing FUSE reads.
                primed = [partial[i] for i in (0, 2, 11, 30)]
                read(primed)
                assert verify(primed) == (4, 0)
                output = subprocess.check_output(
                    ["grep", "-rhF", "sample", str(repo / "warm")], timeout=30,
                )
                assert sorted(output.splitlines(keepends=True)) == sorted(files[n] for n in partial)
                assert verify([n for n in partial if n not in primed]) == (1, 1)

                # At most the first two listed folders get fetched until
                # both batches have been consumed. The larger pack is still
                # capped at 1 MiB. Stopping here leaves folder g untouched.
                os.listdir(repo / "walk")
                first, second, third = tiny_folders[:3]
                os.listdir(repo / "walk/a")
                read(first)
                assert verify(first) == (1, 1)
                os.listdir(repo / "walk/b")
                read(second[:1])
                assert verify(second) == (0, 1)
                read(second[1:])
                os.listdir(repo / "walk/c")
                read(third[:1])
                grouped = [n for folder in tiny_folders[2:6] for n in folder]
                assert verify(grouped, max_group=256) == (0, 1)
                read(grouped)
                assert not origin.calls

                # Two fully consumed mixed folders can narrow the search
                # to their shared src directory. Exclude hidden or unread
                # rules and leave other branches for a real read.
                os.listdir(repo / "nested")
                os.listdir(repo / "nested/src")
                for i, group in enumerate(nested[:15]):
                    folder = (repo / group[0]).parent
                    os.listdir(folder.parent)
                    os.listdir(folder)
                    assert not origin.calls
                    read(group[:1])
                    if i == 0:
                        assert verify(group[:1]) == (1, 0)
                    elif i == 1:
                        assert verify(group) == (0, 1)
                    elif i == 2:
                        assert verify([n for g in nested[2:15] for n in g]) == (0, 1)
                    read(group[1:])
                    if i == 0:
                        assert verify(group[1:]) == (0, 1)
                    assert not origin.calls
                # The last cached, mixed-language directory was itself
                # fully consumed, so the next edge can start a batch.
                os.listdir(repo / "nested/other")
                read(other[:1])
                assert verify(other) == (0, 1)

                # A wider initial window requires sixteen real positions in
                # another still-current listing of this recursive walk.
                for deep, (case, prev, pair) in wide.items():
                    os.listdir(repo / deep)
                    if case == "prelisted":
                        os.listdir(repo / deep / "wide")
                    os.listdir(repo / deep / "small")
                    read(prev[:15 if case == "short" else 16])
                    assert verify(prev) == (1, 1), case
                    if case == "relisted":
                        os.listdir(repo / deep / "small")
                    if case == "restarted":
                        os.listdir(repo / deep)
                    if case == "expired":
                        time.sleep(0.3)
                    if case != "prelisted":
                        os.listdir(repo / deep / "wide")
                    selected = pair[::2] if case == "single" else pair[4:] if case == "inside" else pair
                    read(selected[:2])
                    assert verify(selected[:97 if case == "pair" else 33]) == (1, 1), case

                # A sparse extension walk gets no neighbors until the
                # third matching folder. Limit each group to 8 files and
                # 128 KiB and respect both read and unread rule files.
                read(["leaf-filter/.ignore"])
                assert verify(["leaf-filter/.ignore"]) == (1, 0)
                for case, names in leaves.items():
                    os.listdir(repo / f"leaf-{case}")
                    if case in ("restart", "other-parent"):
                        os.listdir(repo / f"leaf-{case}/src")
                    if case == "prelist":
                        for name in names[:3]:
                            os.listdir((repo / name).parent)
                    for i, name in enumerate(names[:3]):
                        if i == 2 and case in ("restart", "other-parent"):
                            os.listdir((repo / name).parent.parent)
                        if case != "prelist":
                            os.listdir((repo / name).parent)
                        if case == "peer" and i == 2:
                            with ThreadPoolExecutor(1) as peer:
                                peer.submit(read, [name]).result(timeout=5)
                        else:
                            read([name])
                        if i == 2 and case in ("filter", "bytes"):
                            group = names[2:10] if case == "filter" else names[2:4]
                            assert verify(group) == (0, 1)
                            read(group)
                            assert not origin.calls
                        else:
                            assert verify([name]) == (1, 0), (case, i)

                for case, (first, second, third) in walks.items():
                    os.listdir(repo / case)
                    os.listdir(repo / case / "a")
                    read(first[:1])
                    assert verify(first[:1]) == (1, 0), case
                    # Jumping straight to the end of a pack is not a walk.
                    read([first[1], first[-1]] if case == "skipped" else first[1:])
                    assert verify(first[1:]) == (0, 1), case
                    if case == "expired":
                        time.sleep(0.3)
                    if case == "restart":
                        os.listdir(repo / case)
                    os.listdir(repo / case / "b")
                    if case == "peer":
                        with ThreadPoolExecutor(1) as pool:
                            pool.submit(read, second[:1]).result(timeout=5)
                    else:
                        read(second[:1])
                    if case == "scoped":
                        # No siblings outside this walk, hidden paths, large
                        # files or unrelated extensions may join the batch.
                        assert verify(second + third) == (0, 1)
                    elif case == "ignored":
                        assert verify(second) == (0, 1)
                    else:
                        assert verify(second[:1]) == (1, 0), case

                # A depth-first walk can pause between d.go and z.md.
                # The child may inherit the scan only after consuming the
                # exact prefix of the pack up to its location in the parent.
                for case, (parent, child) in branches.items():
                    os.listdir(repo / case)
                    order = {"jump": (0, 1, 3), "short": (0, 1, 2)}
                    read([parent[i] for i in order.get(case, range(4))])
                    assert verify(parent) == (1, 1), case
                    os.listdir(repo / case / "lib")
                    read(child[:1])
                    if case in ("descend", "suffix"):
                        assert verify(child) == (0, 1)
                    else:
                        assert verify(child[:1]) == (1, 0), case

                for case, (first, second, _) in shared.items():
                    os.listdir(repo / case)
                    os.listdir(repo / case / "a")
                    read(first[:2])
                    assert verify(first) == (1, 1), case
                    if case == "prelisted":
                        os.listdir(repo / case / "b")
                    # The two tasks consume disjoint parts of a single pack.
                    # A single missing position must block the next batch.
                    with ThreadPoolExecutor(1) as peer:
                        peer.submit(read, first[36:]).result(timeout=5)
                        read(first[2:35] if case == "hole" else first[2:36])
                    if case == "new-root":
                        os.listdir(repo / case)
                    if case != "prelisted":
                        os.listdir(repo / case / "b")
                    edge = second[-1:] if case == "turn" else second[:1]
                    if case == "new-reader":
                        assert subprocess.check_output(["cat", repo / edge[0]], timeout=5) == files[edge[0]]
                    else:
                        read(edge)
                    if case == "team":
                        assert verify(second) == (0, 1)
                    else:
                        assert verify(edge) == (1, 0), case

        with mount(binary, point, env, "--offline"):
            read(rust + reverse + tests + sparse)
            assert not origin.calls
        # The durable quota disables both ordinary and filtered read-ahead.
        tiny = Client(binary, root / "tiny-patterns", origin)
        tiny.info("limit", "4m")
        with mount(binary, point, dict(tiny.env, PATH=os.environ["PATH"])):
            assert len(os.listdir(repo / "project" / "one")) == 72
            read(rust[:4])
            assert verify(rust[:4]) == (4, 0)
    print("Filtered, reverse, explicitly named and sparse searches fetched exactly the selected blobs.")


def parallel_filters(binary, root):
    """Only agreeing walks can predict a third leaf of the same subtree."""
    nfs = os.uname().sysname != "Linux"

    class HoldingOrigin(Origin):
        held = None
        started = threading.Event()
        release = threading.Event()

        def respond(self, method, path, headers, body):
            response = super().respond(method, path, headers, body)
            if self.held and self.held in body:
                self.started.set()
                assert self.release.wait(timeout=5)
            return response

    point = root / "mnt"
    repo = point / REPO
    cases = ("matching", "reverse", "different", "expired")
    cases += ("serial",) if nfs else ("restart", "relisted", "same-leaf")
    files = {}
    for case in cases:
        for leaf in ("other", "src/a", "src/b", "src/c", "src/.hidden", "src/rules"):
            large = case == "same-leaf" and leaf == "src/a"
            for i in range(44 if large else 10):
                name = f"{case}/{leaf}/f{i:02}." + ("go" if i % 2 else "rs")
                files[name] = name.encode().ljust(64 * KIB) if large else name.encode()
        files[f"{case}/src/rules/.ignore"] = b"*.rs\n"
    with HoldingOrigin() as origin:
        origin.batch = True
        origin.server.RequestHandlerClass.disable_nagle_algorithm = True
        head = origin.add(REPO, files)
        prefix = f"/{REPO}/{head}/"
        env = dict(Client(binary, root / "parallel-filters", origin).env, PATH=os.environ["PATH"])

        def read(name):
            assert (repo / name).read_bytes() == files[name]

        with mount(binary, point, env), ThreadPoolExecutor(1) as peer:
            for case in cases:
                base = repo / case
                os.listdir(base)
                os.listdir(base / "src")
                os.listdir(base / "src/a")
                late = case in ("same-leaf", "relisted")
                peer.submit(os.listdir, base / ("other" if late else "src/b")).result(timeout=5)
                width = 44 if case == "same-leaf" else 10
                a = [f"{case}/src/a/f{i:02}.rs" for i in range(0, width, 2)]
                b = [name.replace("/a/", "/b/") for name in a[:5]]
                if case == "different":
                    b = [f"{case}/src/b/f{i:02}.go" for i in range(1, 10, 2)]
                if case == "reverse":
                    b.reverse()
                origin.calls.clear()
                origin.batches.clear()
                read(a[0])
                other = f"{case}/other/f00.rs"
                peer.submit(read, other if late else b[0]).result(timeout=5)
                overlap = nfs and case != "serial"
                if overlap:
                    # NFS lacks task IDs. Keep a real READ in flight while
                    # the second request reaches its own matching gap.
                    origin.started.clear()
                    origin.release.clear()
                    origin.held = object_id("blob", files[a[1]]).encode()
                    active = peer.submit(read, a[1])
                    try:
                        assert origin.started.wait(timeout=5)
                        if case == "expired":
                            time.sleep(0.3)
                        read(b[1])
                    finally:
                        origin.release.set()
                    active.result(timeout=5)
                    origin.held = None
                else:
                    read(a[1])
                    if case in ("restart", "relisted"):
                        os.listdir(base / "src")
                    if case == "expired":
                        time.sleep(0.3)
                if case == "same-leaf":
                    # The 1 MiB pack stops after 16 more files. A second
                    # worker can start a new run at the first uncached one.
                    peer.submit(os.listdir, base / "src/a").result(timeout=5)
                    peer.submit(read, a[17]).result(timeout=5)
                    peer.submit(read, a[18]).result(timeout=5)
                    expected = a + [other]
                else:
                    if late:
                        peer.submit(os.listdir, base / "src/b").result(timeout=5)
                        peer.submit(read, b[0]).result(timeout=5)
                    if not overlap:
                        peer.submit(read, b[1]).result(timeout=5)
                    expected = a + b + ([other] if late else [])
                if case == "matching":
                    expected += [name.replace("/a/", "/c/") for name in a]
                raw = [p[len(prefix):] for _, p, _ in origin.calls if p.startswith(prefix)]
                actual = Counter(object_id("blob", files[n]) for n in raw)
                for key, wants in origin.batches:
                    assert key == REPO and len(wants) <= 96
                    actual.update(wants)
                assert actual == Counter(object_id("blob", files[n]) for n in expected), case
    print("Parallel filters required matching suffixes, directions and a fresh common ancestor.")


def git_sizes(binary, root, origin):
    point = root / "mnt"
    repo = point / REPO
    files = {f"{i:03}": f"file {i}".encode() for i in range(64)}
    origin.add(REPO, files)
    origin.calls.clear()
    origin.batches.clear()
    origin.corrupt = False
    origin.batch = True
    env = dict(origin.env, GHFS_NO_REST="1", GHFS_CACHE_DIR=str(root / "git-cache"), PATH=os.environ["PATH"])
    with mount(binary, point, env):
        # A long listing already paid for sizes. Use the measurements to
        # batch file reads without probing a single unmeasured neighbor.
        for name in list(files)[:16]:
            assert (repo / name).stat().st_size == len(files[name])
        assert sum(method == "HEAD" for method, _, _ in origin.calls) == 16
        origin.calls.clear()
        for name in list(files)[:16]:
            assert (repo / name).read_bytes() == files[name]
        assert [method for method, _, _ in origin.calls] == ["GET", "GET", "POST"], origin.calls
        assert len(origin.batches) == 1 and len(origin.batches[0][1]) == 14
    print("Git-only scan reused 16 cached lengths with no new size probes.")


def git_only_leaves(binary, root):
    """Only complete walks in tiny, listed folders can measure sibling blobs."""
    if os.uname().sysname != "Linux":
        return
    point = root / "mnt"
    repo = point / REPO
    for case in ("full", "filtered", "parent", "partial", "relisted", "expired", "quota", "oversized"):
        filtered = case in ("filtered", "parent")
        names, files = {}, {}
        for leaf in [*"abcdefg", ".hidden", "aa", "bb"]:
            names[leaf] = []
            suffixes = ["rs", "py"] * 4 if filtered else ["rs", "py", "go", "ts"]
            for i, suffix in enumerate(suffixes):
                name = f"{leaf}/f{i}.{suffix}"
                if case == "parent" and leaf == "c":
                    if suffix != "rs":
                        continue
                    name = f"c{i}.rs"
                files[name] = name.encode()
                if not filtered or suffix == "rs":
                    names[leaf].append(name)
        files["aa/.ignore"] = b"*.rs\n"
        files.update({f"bb/extra{i}.rs": str(i).encode() for i in range(5)})
        if case == "oversized":
            files[names["d"][0]] = b"x" * (128 * KIB + 1)
        ids = {object_id("blob", data): name for name, data in files.items()}
        with Origin() as origin:
            origin.batch = True
            origin.server.RequestHandlerClass.disable_nagle_algorithm = True
            head = origin.add(REPO, files)
            prefix = f"/{REPO}/{head}/"
            client = Client(binary, root / f"git-leaves-{case}", origin)
            if case == "quota":
                client.info("limit", "16m")
            env = dict(client.env, GHFS_NO_REST="1", PATH=os.environ["PATH"])

            def read(paths):
                for name in paths:
                    assert (repo / name).read_bytes() == files[name]

            with mount(binary, point, env):
                os.listdir(repo)
                os.listdir(repo / "a")
                assert not origin.batches and all(m == "POST" for m, _, _ in origin.calls)
                origin.calls.clear()
                read(names["a"])
                assert len(origin.batches) == 1 and len(origin.batches[0][1]) == 3, case
                os.listdir(repo / "b")
                read(names["b"][:1])
                if case == "quota":
                    assert len(origin.batches) == 1
                    continue
                assert len(origin.batches) == 2 and [ids[oid] for oid in origin.batches[1][1]] == names["b"], case
                if case != "partial":
                    read(names["b"][1:])
                if case == "relisted":
                    os.listdir(repo)
                if case == "expired":
                    time.sleep(0.3)
                if case != "parent":
                    os.listdir(repo / "c")
                origin.calls.clear()
                origin.batches.clear()
                read(names["c"][:1])
                raw = [(m, p[len(prefix):]) for m, p, _ in origin.calls if p.startswith(prefix)]
                assert raw and raw[0] == ("HEAD", names["c"][0]), (case, raw)
                if case in ("partial", "relisted", "expired"):
                    assert not origin.batches and raw[1:] == [("GET", names["c"][0])], (case, raw)
                    continue
                expected = [name for leaf in "cdef" for name in names[leaf]]
                assert len(origin.batches) == 1 and [ids[oid] for oid in origin.batches[0][1]] == expected, case
                origin.calls.clear()
                if case == "oversized":
                    # A failed guess publishes none of the other candidates.
                    assert raw[1:] == [("GET", names["c"][0])]
                    read(names["c"][1:2])
                    assert [m for m, _, _ in origin.calls] == ["HEAD", "GET"]
                else:
                    assert len(raw) == 1
                    read(expected)
                    assert not origin.calls
    print("Git-only sibling measurements required complete walks and respected filters, quota and size limits.")


def git_only_scans(binary, root):
    """An unsized Git tree may predict a few neighbors only after real reads."""
    point = root / "mnt"
    repo = point / REPO
    for case in ("good", "mixed", "size", "total", "wire", "corrupt"):
        names = [f"f{i:03}.rs" for i in range(64 if case == "good" else 16)]
        files = {name: name.encode().ljust(4096) for name in names}
        files.update({f"f{i:03}.png": f"image {i}".encode() for i in range(len(names))})
        # One larger source file can fit within the combined budget. Test
        # the individual, total inflated and wire limits independently.
        if case == "mixed":
            files[names[2]] = b"s" * (64 * KIB + 1)
            files[names[3]] = b"t" * (128 * KIB)
        elif case == "size":
            files[names[2]] = b"s" * (128 * KIB + 1)
        elif case == "total":
            for name in names[2:9]:
                files[name] = name.encode().ljust(64 * KIB + 1)
        elif case == "wire":
            files[names[2]] = random.Random(81).randbytes(2 << 20)
        files["link"] = ("120000", names[0].encode())
        files["stat"] = b"metadata only"
        ids = {name: object_id("blob", files[name]) for name in names}
        with ScanOrigin() as origin:
            origin.batch = True
            origin.server.RequestHandlerClass.disable_nagle_algorithm = True
            head = origin.add(REPO, files)
            prefix = f"/{REPO}/{head}/"
            env = dict(origin.env, GHFS_NO_REST="1", GHFS_CACHE_DIR=str(root / f"git-{case}"),
                       PATH=os.environ["PATH"])
            with mount(binary, point, env):
                assert set(os.listdir(repo)) == set(files)
                assert not origin.batches and all(m == "POST" for m, _, _ in origin.calls), origin.calls
                origin.calls.clear()
                assert (repo / "stat").stat().st_size == len(files["stat"])
                assert origin.calls == [("HEAD", prefix + "stat", None)], origin.calls
                origin.calls.clear()
                origin.corrupt = case == "corrupt"
                for i, name in enumerate(names):
                    assert (repo / name).read_bytes() == files[name], (case, name)
                    if i == 0:
                        assert not origin.batches
                    if i == 1:
                        assert len(origin.batches) == 1, (case, origin.calls)
                        assert origin.batches[0][1][:2] == [ids[names[1]], ids[names[2]]]
                origin.corrupt = False
                assert not any(p.startswith("/repos/") for _, p, _ in origin.calls), origin.calls
                heads = [p[len(prefix):] for m, p, _ in origin.calls if m == "HEAD"]
                raw = [p[len(prefix):] for m, p, _ in origin.calls if m == "GET"]
                assert set(heads) <= set(names) and set(raw) <= set(names), origin.calls
                wanted = Counter(ids[name] for name in raw)
                for j, (key, batch) in enumerate(origin.batches):
                    cap = 8 if j == 0 else 16 if j == 1 else 32
                    assert key == REPO and 2 <= len(batch) <= cap and set(batch) <= set(ids.values())
                    wanted.update(batch)
                if case in ("good", "mixed"):
                    assert 2 <= len(heads) <= 6, heads
                    assert wanted == Counter(ids.values()), wanted
                else:
                    # A bad pack publishes no neighbors and suppresses further
                    # speculative attempts. Large raw files may need two GETs.
                    assert len(origin.batches) == 1 and set(raw) == set(names), (case, origin.calls)
                # A failed size prediction must not disable ordinary Git reads.
                origin.batches.clear()
                assert os.readlink(repo / "link") == names[0]
                assert origin.batches == [(REPO, [object_id("blob", names[0].encode())])]
            if case in ("good", "mixed"):
                origin.calls.clear()
                with mount(binary, point, env, "--offline"):
                    for name in names:
                        assert (repo / name).read_bytes() == files[name]
                    assert not origin.calls, origin.calls
    print("Git-only scans checked filtered read-ahead, size and wire limits, corrupt fallback and offline reuse.")


def overlap(binary, root):
    """Hold a single transfer or a pack while its peer asks for the same object by another path."""
    class HeldOrigin(Origin):
        def __init__(self, hold):
            super().__init__()
            self.batch = True
            self.hold = hold
            self.started = {key: threading.Event() for key in ("raw", "pack")}
            self.release = threading.Event()

        def respond(self, method, path, headers, body):
            response = super().respond(method, path, headers, body)
            kind = None
            if path.endswith("/mirror/alias"):
                kind = "raw"
            elif path == f"/{REPO}.git/git-upload-pack" and body.startswith(packet("command=fetch")):
                kind = "pack"
            if kind:
                self.started[kind].set()
                if kind == self.hold:
                    self.release.wait(timeout=10)
            return response

    point = root / "mnt"
    repo = point / REPO
    files = {f"{i:03d}": f"content {i}".encode() for i in range(34)}
    # Distinct blob keys sharing a lock stripe must still fit in the same pack.
    files["005"], files["006"] = b"content 472", b"content 1641"
    files["017"] = b"compressible alias" * 256
    expected = Counter(object_id("blob", data) for data in files.values())
    cases = [(held, peer, "017") for held in ("raw", "pack") for peer in ("mount", "cli")]
    cases.append(("raw", "cli", "002"))
    cases.append(("pack", "git-only", "017"))
    for held, peer, alias in cases:
        files["mirror/alias"] = files[alias]
        with HeldOrigin(held) as origin:
            head = origin.add(REPO, files)
            client = Client(binary, root / f"overlap-{held}-{peer}-{alias}", origin)
            env = dict(client.env, PATH=os.environ["PATH"])
            with mount(binary, point, env), ThreadPoolExecutor(3) as pool:
                assert os.listdir(repo / "mirror") == ["alias"]
                for name in ("000", "001"):
                    assert (repo / name).read_bytes() == files[name]
                calls = {"pack": (repo / "002").read_bytes, "raw": (repo / "mirror/alias").read_bytes}
                if peer == "cli":
                    calls["raw"] = partial(client.run, "cat", REPO + "/mirror/alias")
                elif peer == "git-only":
                    # Another repo shares the blob but lacks its length.
                    origin.add("other/repo", {"mirror/alias": files[alias]})
                    assert client.run("ls", "other/repo/mirror", GHFS_NO_REST="1") == b"alias\n"
                    calls["raw"] = partial(client.run, "cat", "other/repo/mirror/alias", GHFS_NO_REST="1")
                work = {held: pool.submit(calls[held])}
                try:
                    assert origin.started[held].wait(timeout=5), (held, peer, origin.calls)
                    other = "raw" if held == "pack" else "pack"
                    work[other] = pool.submit(calls[other])
                    if alias == "002":
                        # Waiting for the demanded blob must release the scan lock.
                        assert not origin.started["pack"].wait(timeout=0.15)
                        assert not work["pack"].done()
                        assert pool.submit((repo / "003").read_bytes).result(timeout=3) == files["003"]
                    elif held == "raw":
                        # A speculative neighbor must not delay the requested file.
                        assert work["pack"].result(timeout=3) == files["002"]
                    else:
                        # A reader of an active want waits for the pack's publication.
                        assert not origin.started["raw"].wait(timeout=0.15), peer
                finally:
                    origin.release.set()
                assert work["raw"].result(timeout=5) == files[alias]
                assert work["pack"].result(timeout=5) == files["002"]
                if held == "pack":
                    assert not origin.started["raw"].is_set(), (peer, origin.calls)
            prefix = f"/{REPO}/{head}/"
            raw = [path[len(prefix):] for _, path, _ in origin.calls if path.startswith(prefix)]
            requested = Counter(object_id("blob", files[name]) for name in raw)
            assert len(origin.batches) == 1, (held, peer, origin.calls)
            requested.update(origin.batches[0][1])
            assert requested == expected, (held, peer, raw, requested - expected, expected - requested)
    print("Overlapping Git packs and raw reads shared every blob across threads and CLI processes.")


def parallel_scans(binary, root):
    """Verify independent reserved scans can share a pack without sharing their claims."""
    if os.uname().sysname != "Linux":
        return  # Only FUSE supplies reader task IDs.
    point = root / "mnt"
    repo = point / REPO
    files, waves = {}, []
    # Exact 256-object/1 MiB boundary, overlapping OIDs, both overflows,
    # and a bad response after several successful publications.
    for label, workers, width, kib in (
        ("exact", 4, 65, 4), ("overlap", 4, 65, 4), ("count", 8, 41, 1),
        ("bytes", 4, 32, 16), ("corrupt", 4, 8, 1),
    ):
        folders = [[f"{label}/{i}/{j:03}.rs" for j in range(width)] for i in range(workers)]
        for names in folders:
            for name in names:
                files[name] = name.encode().ljust(kib * KIB)
            if label == "overlap":
                files[names[-1]] = files[folders[0][-1]]
        waves.append((label, folders))

    with ScanOrigin() as origin:
        origin.batch = True
        origin.delay = 0.01
        origin.server.RequestHandlerClass.disable_nagle_algorithm = True
        head = origin.add(REPO, files)
        prefix = f"/{REPO}/{head}/"
        env = dict(Client(binary, root / "combined", origin).env, PATH=os.environ["PATH"])
        largest = 0
        with mount(binary, point, env), ThreadPoolExecutor(8) as pool:
            for label, folders in waves:
                def begin():
                    origin.calls.clear()
                    origin.batches.clear()
                    origin.corrupt = label == "corrupt"

                ready = threading.Barrier(len(folders), action=begin, timeout=15)

                def scan(names):
                    assert len(os.listdir((repo / names[0]).parent)) == len(names)
                    assert (repo / names[0]).read_bytes() == files[names[0]]
                    ready.wait()  # Align the second reads after the first raw transfer.
                    for name in names[1:]:
                        assert (repo / name).read_bytes() == files[name], name

                list(pool.map(scan, folders))
                expected = Counter(set(object_id("blob", files[n]) for group in folders for n in group[1:]))
                fetched = Counter(object_id("blob", files[path[len(prefix):]])
                                  for _, path, _ in origin.calls if path.startswith(prefix))
                assert origin.batches
                for key, batch in origin.batches:
                    assert key == REPO and 2 <= len(batch) <= 256
                    assert sum(len(origin.blobs[key, oid]) for oid in batch) <= 1 << 20
                    if not origin.corrupt:
                        fetched.update(batch)
                        largest = max(largest, len(batch))
                assert fetched == expected, (label, fetched - expected, expected - fetched)
        assert largest > 64, "no independent scan windows shared a Git request"
        origin.calls.clear()
        with mount(binary, point, env, "--offline"):
            for name, data in files.items():
                assert (repo / name).read_bytes() == data
        assert not origin.calls
    print(f"Parallel scans shared up to {largest} objects. Caps, duplicate IDs and corrupt fallback passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    binary = parser.parse_args().binary.resolve()
    scratch = Path(tempfile.mkdtemp(prefix="ghfs-scan-", dir="/tmp")).resolve()
    try:
        with ScanOrigin() as server:
            exercise(binary, scratch, server)
            git_sizes(binary, scratch, server)
        search_patterns(binary, scratch)
        parallel_filters(binary, scratch)
        git_only_scans(binary, scratch)
        git_only_leaves(binary, scratch)
        overlap(binary, scratch)
        parallel_scans(binary, scratch)
    finally:
        if mounted(scratch / "mnt"):
            unmount(scratch / "mnt", force=True)
        shutil.rmtree(scratch)
