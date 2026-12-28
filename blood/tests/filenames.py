"""Round-trip Git's byte filenames through the CLI and an optional scratch FUSE mount."""

import argparse
import json
import os
import tempfile
from pathlib import Path
from urllib.parse import unquote_to_bytes

from mount import mount
from origin import Origin, object_id
from system import Client

REPO = "owner/names"
DIR = b"dir-\xfe"
NESTED = DIR + b"/child"
FILES = {
    b"README": b"legacy regular-file mode\n",
    b"\xff": b"one invalid byte\n",
    "\ufffd".encode(): b"actual replacement character\n",
    b"%FF": b"literal percent sign\n",
    b"x" * 254 + b"\xfd": b"full-length name\n",
    NESTED: b"inside a non-UTF-8 directory\n",
}


def names(prefix):
    return sorted({path[len(prefix) :].split(b"/")[0] for path in FILES if path.startswith(prefix)})


class ByteNames(Origin):
    def __init__(self):
        super().__init__()
        self.batch = True
        self.ids = {}
        self.root = self.tree(b"")
        commit = f"tree {self.root}\n\nfixture\n".encode()
        self.head = object_id("commit", commit)
        self.refs[REPO, "HEAD"] = self.head
        self.objects[REPO, self.head] = (1, commit)
        self.trees[REPO, self.head] = self.trees[REPO, self.root]
        self.raw = f"/{REPO}/{self.head}/"

    def tree(self, prefix):
        # Git packs preserve the original bytes. The JSON API can collapse
        # distinct names to U+FFFD, including a real U+FFFD in this tree.
        data = bytearray()
        rows = []
        for name in names(prefix):
            path = prefix + name
            if path == DIR:
                mode = "40000"
                oid = self.tree(path + b"/")
                row = {"mode": "040000", "type": "tree"}
            else:
                mode = "100664" if path == b"README" else "100644"
                oid = object_id("blob", FILES[path])
                self.blobs[REPO, oid] = FILES[path]
                row = {"mode": mode, "type": "blob", "size": len(FILES[path])}
            self.ids[path] = oid
            data.extend(mode.encode() + b" " + name + b"\0" + bytes.fromhex(oid))
            rows.append(dict(row, path=name.decode(errors="replace"), sha=oid))
        oid = object_id("tree", data)
        self.objects[REPO, oid] = (2, bytes(data))
        self.trees[REPO, oid] = rows
        return oid

    def respond(self, method, path, headers, body):
        if path.startswith(self.raw):
            # These small files fit in one response, even for a ranged GET.
            name = unquote_to_bytes(path[len(self.raw) :])
            if name not in FILES:
                return 400, b"", {}
            return 200, FILES[name], {}
        return super().respond(method, path, headers, body)


def json_name(field, raw):
    try:
        return {field: raw.decode()}
    except UnicodeDecodeError:
        return {field: None, field + "_hex": raw.hex()}


def cli(binary, root, origin, git_only):
    client = Client(binary, root / f"cli-{git_only}", origin)
    client.env["GHFS_NO_REST"] = str(int(git_only))
    base = REPO.encode()
    origin.tree_wants.clear()
    for options in ((), ("--offline",)):
        origin.calls.clear()
        for prefix in (b"", DIR + b"/"):
            path = os.path.join(base, prefix.rstrip(b"/")) if prefix else base
            plain = client.run("ls", path, *options)
            assert sorted(plain.splitlines(keepends=True)) == [n + b"\n" for n in names(prefix)], plain
            rows = json.loads(client.run("ls", path, "--json", *options))
            assert len(rows) == len(names(prefix))
            for name, row in zip(plain.splitlines(), rows):
                raw = prefix + name
                assert row.pop("size") in (None, len(FILES.get(raw, b"")))
                mode = 0o40500 if raw == DIR else 0o100400
                assert row == dict(json_name("name", name), mode=mode, oid=origin.ids[raw]), row

        for raw, oid in origin.ids.items():
            path = os.path.join(base, raw)
            data = FILES.get(raw, b"")
            if raw != DIR:
                assert client.run("cat", path, *options) == data
            row = json.loads(client.run("stat", path, "--json", *options))
            mode = 0o40500 if raw == DIR else 0o100400
            assert row == dict(
                json_name("path", raw), repo=REPO, commit=origin.head, oid=oid, size=len(data), mode=mode
            ), row
        if options:
            assert not origin.calls, origin.calls
        else:
            assert (REPO, origin.root) in origin.tree_wants, origin.tree_wants
            assert any(p.startswith("/repos/") for _, p, _ in origin.calls) == (not git_only)
            raw_gets = {
                unquote_to_bytes(p[len(origin.raw) :])
                for m, p, _ in origin.calls
                if m == "GET" and p.startswith(origin.raw)
            }
            assert raw_gets == set(FILES), origin.calls


def scratch_mount(binary, root, origin):
    point = root / "mnt"
    point.mkdir()
    base = os.fsencode(point / REPO)
    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "mounted"), PATH=os.environ["PATH"])
    for options in ((), ("--offline",)):
        origin.calls.clear()
        with mount(binary, point, env, *options):
            assert sorted(os.listdir(base)) == names(b"")
            assert os.listdir(os.path.join(base, DIR)) == [b"child"]
            for raw, data in FILES.items():
                path = os.path.join(base, raw)
                assert os.stat(path).st_size == len(data)
                with open(path, "rb") as f:
                    assert f.read() == data, raw
        if options:
            assert not origin.calls, origin.calls
    print("FUSE preserved byte filenames, directory traversal and contents across an offline remount")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--mount", action="store_true")
    args = parser.parse_args()
    binary = args.binary.resolve()
    with tempfile.TemporaryDirectory() as temp, ByteNames() as origin:
        root = Path(temp).resolve()
        for git_only in (False, True):
            cli(binary, root, origin, git_only)
        # A cold nested operation initially receives a lossy recursive Trees response.
        origin.calls.clear()
        origin.tree_wants.clear()
        cold = Client(binary, root / "recursive", origin)
        assert cold.run("cat", os.path.join(REPO.encode(), NESTED)) == FILES[NESTED]
        assert origin.calls[0] == ("GET", f"/repos/{REPO}/git/trees/HEAD?recursive=1", None)
        assert (REPO, origin.root) in origin.tree_wants
        print("CLI plain and JSON names, raw URL bytes, Git-only and offline reads passed")
        if args.mount:
            scratch_mount(binary, root, origin)
