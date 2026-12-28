"""Check which blobs filtered searches download on a scratch FUSE or NFS mount."""

import argparse
import os
import shutil
import subprocess
import tempfile
from collections import Counter
from pathlib import Path
from urllib.parse import unquote

from mount import mount
from origin import Origin, object_id

REPO = "owner/filters"


def exercise(binary, root, origin):
    point = root / "mnt"
    point.mkdir()
    repo = point / REPO
    files = {}

    def group(folder, pattern, count):
        names = [f"{folder}/" + pattern.format(i) for i in range(count)]
        for name in names:
            files[name] = f"needle {name}\n".encode()
        return names

    # Make every blob unique, including each ignore file. All cases can
    # then share a mount without earlier downloads masking extra requests.
    def ignored(case, rule, nested=False):
        folder = f"{case}/src" if nested else case
        prefix = "excluded" if case == "direct" else f"excluded{case}"
        files[f"{case}/{rule}"] = f"{prefix}*.rs\n".encode()
        selected = group(folder, "a{:03}.rs", 4)
        skipped = group(folder, prefix + "{:03}.rs", 90)
        return selected, skipped

    direct, excluded = ignored("direct", ".ignore", nested=True)
    included, _ = ignored("except", ".ignore")
    files["except/.ignore"] += b"!excludedexcept000.rs\n!excludedexcept001.rs\n"
    included += ["except/excludedexcept000.rs", "except/excludedexcept001.rs"]
    mixed = group("typescript", "a{:03}.ts", 4)
    for i in (1, 3):
        old = mixed[i]
        mixed[i] = old + "x"
        files[mixed[i]] = files.pop(old)
    group("typescript", "image{:03}.png", 90)
    visible = group("packages/src", "f{:03}.go", 3) + group("packages/tests", "f{:03}.go", 3)
    group("packages/vendor", "f{:03}.go", 90)
    pairs = group("named", "a{:03}.py", 92)
    dotfiles = group("dotfiles", ".a{:03}.rs", 64)
    group("dotfiles", "b{:03}.rs", 30)
    stems = ["stems/" + name for name in ("a_test.rs", "b_test.js", "c_test.hs", "d_test.hs")]
    for name in [*stems, "stems/ééé.rs", "stems/f🙂🙂.rs"]:
        files[name] = f"needle {name}\n".encode()
    spaces = group("spaces", "space{:03}.rs", 4)
    group("spaces", " space{:03}.rs", 90)
    files["spaces/.ignore"] = b" space*.rs  \r\n"
    braces = group("braces", "a{:03}.gen.rs", 8)
    group("braces", "no{:03}.gen.rs", 8)
    files["braces/.ignore"] = b"{no*,never*}.rs\n"
    exceptions = {}
    for case, rule in (("level", "vendor/*"), ("branch", "vendor/**")):
        files[f"{case}/.ignore"] = f"{rule}\n!vendor/keep*.rs\n".encode()
        exceptions[case] = group(f"{case}/vendor", "keep{:03}.rs", 4)
        group(f"{case}/vendor", "no{:03}.rs", 90)
    hidden = {}
    tests = {}
    for case in ("replay", "rg"):
        hidden[case] = group(case + "-hidden", "z{:03}.rs", 4)
        group(case + "-hidden", ".hidden{:03}.rs", 90)
        tests[case] = group(case + "-tests", "a{:03}_test.go", 3)
        group(case + "-tests", "m{:03}.go", 90)

    # Reading the three rules in rg's normal order looks like a reverse
    # scan. Even a names-only walk used to fetch neighbors of .gitignore.
    probes = ["probes/" + name for name in (".rgignore", ".ignore", ".gitignore")]
    for i, name in enumerate(probes):
        files[name] = f"unrelated{i}*\n".encode()
    group("probes", ".a{:03}.rs", 32)
    group("probes", "visible{:03}.rs", 1)

    rules = {
        "local": ".ignore",
        "ripgrep": ".rgignore",
        "git": ".gitignore",
        "nested": ".ignore",
        "warm": ".ignore",
    }
    searches = {case: ignored(case, rule, nested=case == "nested") for case, rule in rules.items()}
    origin.batch = True
    origin.server.RequestHandlerClass.disable_nagle_algorithm = True
    head = origin.add(REPO, files)
    raw_prefix = f"/{REPO}/{head}/"
    by_oid = {object_id("blob", data): name for name, data in files.items()}
    assert len(by_oid) == len(files)

    def verify(expected):
        # Count both transport paths. Correct stdout alone cannot detect
        # speculative downloads of files the search never opened.
        actual = Counter()
        for method, path, _ in origin.calls:
            assert method != "HEAD" and "/git/blobs/" not in path, (method, path)
            if path.startswith(raw_prefix):
                actual[unquote(path[len(raw_prefix) :])] += 1
        for key, wants in origin.batches:
            assert key == REPO
            actual.update(by_oid[oid] for oid in wants)
        wanted = Counter(expected)
        assert actual == wanted, ("extra", actual - wanted, "missing", wanted - actual)
        batches = len(origin.batches)
        origin.calls.clear()
        origin.batches.clear()
        return batches

    def read(paths):
        for path in paths:
            assert (repo / path).read_bytes() == files[path], path

    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "cache"), GHFS_HEAD_TTL="7200", PATH=os.environ["PATH"])
    with mount(binary, point, env):
        # Replay the read-before-readdir order even when rg is unavailable.
        read(probes)
        os.listdir(repo / "probes")
        verify(probes)
        read(["direct/.ignore"])
        os.listdir(repo / "direct")
        os.listdir(repo / "direct/src")
        read(direct)
        verify(["direct/.ignore", *direct])
        # Ignore hints affect speculation only. Every pathname stays usable.
        read(excluded[-1:])
        verify(excluded[-1:])
        os.listdir(repo / "replay-hidden")
        read(reversed(hidden["replay"]))
        verify(hidden["replay"])
        os.listdir(repo / "replay-tests")
        read(tests["replay"])
        verify(tests["replay"])
        os.listdir(repo / "dotfiles")
        read(dotfiles)
        assert verify(dotfiles) > 0
        # Comparing "_test" with an unrelated multibyte stem must never
        # split a UTF-8 character, even in a file the client never opens.
        os.listdir(repo / "stems")
        read(stems)
        verify(stems)
        # A language filter can span related suffixes. A walk through
        # two tiny packages gives no evidence for a large third one.
        for scope, options, expected in (
            ("typescript", ["--include=*.ts", "--include=*.tsx"], mixed),
            ("packages", ["--exclude-dir=vendor"], visible),
        ):
            result = subprocess.check_output(["grep", "-rlF", *options, "needle", repo / scope], timeout=30)
            assert sorted(result.splitlines()) == sorted(os.fsencode(repo / name) for name in expected)
            verify(expected)
        if os.uname().sysname == "Linux":
            # FUSE can tell separate processes from the walker that
            # performed the listing. NFS lacks the task ID.
            os.listdir(repo / "named")
            for name in pairs[:2]:
                assert subprocess.check_output(["cat", repo / name], timeout=10) == files[name]
            verify(pairs[:2])
        print("Directory replay fetched only the rule files and selected source files.")

        rg = shutil.which("rg")
        if not rg:
            print("Skipping real ripgrep searches because rg is unavailable.")
            return

        def search(case, expected, *options, listing=False):
            action = ["--files"] if listing else ["-lF", "needle"]
            cmd = [
                rg, "--no-config", "--no-ignore-parent", "--no-ignore-global",
                "-j1", *options, *action, str(repo / case),
            ]
            output = subprocess.check_output(cmd, env={"PATH": os.environ["PATH"]}, timeout=30, text=True)
            actual = [str(Path(line).relative_to(repo)) for line in output.splitlines()]
            assert sorted(actual) == sorted(expected), (case, actual)

        for case, rule in rules.items():
            selected, skipped = searches[case]
            options = ["--no-require-git"] if rule == ".gitignore" else []
            expected = [f"{case}/{rule}", *selected]
            if case == "warm":
                search(case, selected, listing=True)
                verify([f"{case}/{rule}"])
                expected = selected
            search(case, selected, *options)
            verify(expected)
            if case == "warm":
                search(case, selected + skipped, "--no-ignore")
                assert verify(skipped) > 0
                search(case, selected + skipped, "--no-ignore")
                verify([])

        search("except", included)
        verify(["except/.ignore", *included])
        for case, selected in exceptions.items():
            search(case, selected, "--sort", "path")
            verify([f"{case}/.ignore", *selected])
        search("spaces", spaces, "--sortr", "path")
        verify(["spaces/.ignore", *spaces])
        search("braces", braces, "--sort", "path")
        verify(["braces/.ignore", *braces])
        search("rg-hidden", hidden["rg"], "--sortr", "path")
        verify(hidden["rg"])
        search("rg-tests", tests["rg"], "--sort", "path", "-g", "*_test.go")
        verify(tests["rg"])
        print("Ripgrep fetched only selected objects across ignore rules, globs and repeated walks.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    binary = parser.parse_args().binary.resolve()
    with tempfile.TemporaryDirectory(prefix="ghfs-ignore-", dir="/tmp") as scratch, Origin() as server:
        exercise(binary, Path(scratch).resolve(), server)
