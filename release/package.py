"""Build native release archives and assemble the files for one GitHub release."""

import argparse
import hashlib
import platform
import re
import shutil
import subprocess
import tarfile
from pathlib import Path

TARGETS = {
    "x86_64-unknown-linux-gnu": ("Linux", "x86_64", "SHA_X86_64_LINUX"),
    "aarch64-unknown-linux-gnu": ("Linux", "aarch64", "SHA_AARCH64_LINUX"),
    "aarch64-apple-darwin": ("Darwin", "arm64", "SHA_AARCH64_MACOS"),
}
RELEASE = Path(__file__).resolve().parent
ROOT = RELEASE.parent
NOTICES = ("LICENSE", "THIRD-PARTY-NOTICES.md", "UNICODE-LICENSE.txt")
VERSION = re.search(r'(?m)^\s*version: "([0-9]+\.[0-9]+\.[0-9]+)"$', (ROOT / "blood/package.blood").read_text())[1]


def check(condition, message):
    if not condition:
        raise SystemExit(message)


def archive(target, dest):
    system, machine, _ = TARGETS[target]
    check((platform.system(), platform.machine()) == (system, machine), f"wrong host for {target}")
    binary = ROOT / "blood/ghfs"
    version = subprocess.check_output([binary, "--version"], text=True).strip()
    check(version == f"ghfs {VERSION} (Blood)", f"unexpected version {version!r}")
    if system == "Linux":
        libs = subprocess.check_output(["ldd", binary], text=True)
        check("not found" not in libs and "libfuse3.so" in libs, "missing runtime dependency")
    else:
        libs = subprocess.check_output(["otool", "-L", binary], text=True)
        subprocess.run(["codesign", "--verify", "--strict", binary], check=True)
        check(all(row.strip().startswith("/usr/lib/") for row in libs.splitlines()[1:]),
              "release must use only macOS system libraries")
    print(libs)
    check("libgit2" not in libs, "release depends on libgit2")
    compiler = shutil.which("blood")
    check(compiler, "put the pinned Blood compiler on PATH to include its notices")
    docs = Path(compiler).resolve().parent
    if not (docs / "LICENSE").is_file():
        docs = docs.parent / "share/doc/blood"
    contents = {"ghfs": binary, "LICENSE": ROOT / "LICENSE", "README.md": ROOT / "README.md"}
    contents.update({f"blood/{file}": docs / file for file in NOTICES})
    name = f"ghfs-{target}"
    dest.mkdir(parents=True, exist_ok=True)
    with tarfile.open(dest / f"{name}.tar.xz", "w:xz", format=tarfile.USTAR_FORMAT) as output:
        for member, path in contents.items():
            info = tarfile.TarInfo(f"{name}/{member}")
            info.size = path.stat().st_size
            info.mode = 0o755 if path == binary else 0o644
            with path.open("rb") as src:
                output.addfile(info, src)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def assemble(dest):
    archives = [dest / f"ghfs-{target}.tar.xz" for target in TARGETS]
    check(set(dest.iterdir()) == set(archives), "expected one archive per supported platform")
    values = {"VERSION": VERSION}
    for target, path in zip(TARGETS, archives):
        name = f"ghfs-{target}"
        with tarfile.open(path, "r:xz") as bundle:
            expected = [f"{name}/{file}" for file in ("ghfs", "LICENSE", "README.md")]
            expected.extend(f"{name}/blood/{file}" for file in NOTICES)
            check(bundle.getnames() == expected and all(info.isfile() for info in bundle),
                  f"unexpected contents of {path}")
            check(bundle.getmember(expected[0]).mode == 0o755, f"bad executable mode in {path}")
        values[TARGETS[target][2]] = digest(path)
    source = dest / "source.tar.gz"
    subprocess.run(["git", "archive", "--format=tar.gz", f"--prefix=ghfs-{VERSION}/",
                    "-o", source.resolve(), "HEAD"], cwd=ROOT, check=True)
    archives.append(source)
    files = list(archives)
    for name in ("ghfs-installer.sh", "ghfs.rb"):
        text = (RELEASE / (name + ".in")).read_text()
        for key, value in values.items():
            check(f"@{key}@" in text, f"{name} is missing {key}")
            text = text.replace(f"@{key}@", value)
        check(not re.search(r"@[A-Z0-9_]+@", text), f"unresolved substitution in {name}")
        path = dest / name
        path.write_text(text)
        files.append(path)
    with (dest / "sha256.sum").open("w") as checksums:
        for path in sorted(files):
            line = f"{digest(path)} *{path.name}\n"
            checksums.write(line)
            if path in archives:
                (dest / (path.name + ".sha256")).write_text(line)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dest", type=Path, default=ROOT / "dist")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("archive").add_argument("target", choices=TARGETS)
    sub.add_parser("assemble")
    sub.add_parser("version")
    args = parser.parse_args()
    if args.command == "archive":
        archive(args.target, args.dest)
    elif args.command == "assemble":
        assemble(args.dest)
    else:
        print(VERSION)
