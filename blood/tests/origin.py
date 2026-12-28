"""Loopback GitHub Trees, raw bytes, Git Blobs and Git v2 ls-refs/fetch fixture."""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote


def object_id(kind, data):
    h = hashlib.sha1(f"{kind} {len(data)}\0".encode())
    h.update(data)
    return h.hexdigest()


def packet(line):
    data = (line + "\n").encode()
    return f"{4 + len(data):04x}".encode() + data


def pack_response(blobs):
    return object_pack([(3, data) for data in blobs])


def object_pack(objects):
    """A v2 pack with whole objects. Split the checksum to exercise sideband framing."""
    pack = bytearray(b"PACK\0\0\0\2" + len(objects).to_bytes(4, "big"))
    for kind, data in objects:
        size = len(data)
        header = (kind << 4) | (size & 15)
        size >>= 4
        while size:
            pack.append(0x80 | header)
            header = size & 127
            size >>= 7
        pack.append(header)
        pack.extend(zlib.compress(data))
    pack.extend(hashlib.sha1(pack).digest())
    result = bytearray(packet("packfile"))
    for offset in range(0, len(pack) - 1, 32768):
        chunk = pack[offset : min(offset + 32768, len(pack) - 1)]
        result.extend(f"{len(chunk) + 5:04x}\x01".encode() + chunk)
    return bytes(result) + b"0006\x01" + pack[-1:] + b"0000"


class Origin:
    """Use as a context manager. Calls are (method, encoded path, Range or None)."""

    def __init__(self):
        self.calls = []
        self.delay = 0
        self.truncate = False
        self.batch = False
        self.batches = []
        self.tree_wants = []
        self.tree_groups = []
        self.auth_received = False
        self.refs = {}
        self.objects = {}
        self.trees = {}
        self.blobs = {}
        self.files = {}
        origin = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def handle(self):
                try:
                    super().handle()
                except (BrokenPipeError, ConnectionResetError):
                    pass  # Tests also cover clients aborting oversized responses.

            def do_GET(self):
                if self.headers.get("Authorization"):
                    origin.auth_received = True
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                origin.calls.append((self.command, self.path, self.headers.get("Range")))
                if origin.delay:
                    time.sleep(origin.delay)
                code, data, headers = origin.respond(self.command, self.path, self.headers, body)
                self.send_response(code)
                self.send_header("Content-Length", str(len(data)))
                for name, value in headers.items():
                    self.send_header(name, value)
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)

            do_POST = do_GET
            do_HEAD = do_GET

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.05,), daemon=True)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.env = {
            "GHFS_API_URL": self.url,
            "GHFS_RAW_URL": self.url,
            "GHFS_GIT_URL": self.url,
            "NO_PROXY": "127.0.0.1",
            "no_proxy": "127.0.0.1",
        }

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def add(self, repo, files, ref="HEAD"):
        """Map paths to bytes or (Git mode string, bytes). Old commits stay readable."""
        repo = repo.lower()
        root = {}
        bodies = {}
        for path, value in files.items():
            mode, data = value if isinstance(value, tuple) else ("100644", value)
            *folders, name = path.split("/")
            folder = root
            for part in folders:
                folder = folder.setdefault(part, {})
            oid = object_id("blob", data)
            folder[name] = (mode, oid, len(data))
            self.blobs[repo, oid] = bodies[path] = data

        def tree(folder):
            rows = []
            payload = bytearray()
            # Git compares a directory as if its name ended in '/'. For
            # example, include/git2.h sorts before include/git2/.
            def tree_order(pair):
                name, item = pair
                return name.encode() + (b"/" if isinstance(item, dict) else b"")

            for name, item in sorted(folder.items(), key=tree_order):
                if isinstance(item, dict):
                    row = {"path": name, "mode": "040000", "type": "tree", "sha": tree(item)}
                else:
                    mode, oid, size = item
                    kind = "commit" if mode == "160000" else "blob"
                    row = {"path": name, "mode": mode, "type": kind, "sha": oid, "size": size}
                rows.append(row)
                payload.extend(f"{row['mode'].lstrip('0')} {name}\0".encode())
                payload.extend(bytes.fromhex(row["sha"]))
            oid = object_id("tree", payload)
            self.objects[repo, oid] = (2, bytes(payload))
            self.trees[repo, oid] = rows
            return oid

        top = tree(root)
        content = f"tree {top}\n\nfixture\n".encode()
        commit = object_id("commit", content)
        self.objects[repo, commit] = (1, content)
        self.files[repo, commit] = bodies
        self.trees[repo, commit] = self.trees[repo, top]
        if ref != "HEAD" and not ref.startswith("refs/"):
            ref = "refs/heads/" + ref
        self.refs[repo, ref] = commit
        return commit

    def git_object(self, repo, oid):
        if (repo, oid) in self.blobs:
            return 3, self.blobs[repo, oid]
        return self.objects.get((repo, oid))

    def add_tag(self, repo, target):
        """Return the content-derived ID of an annotated tag."""
        repo = repo.lower()
        kind, _ = self.git_object(repo, target)
        name = {1: "commit", 2: "tree", 3: "blob", 4: "tag"}[kind]
        data = f"object {target}\ntype {name}\ntag sample\n\nfixture\n".encode()
        oid = object_id("tag", data)
        self.objects[repo, oid] = (4, data)
        return oid

    def pin_response(self, repo, oid):
        objects = []
        while True:
            entry = self.git_object(repo, oid)
            if entry is None:
                return f"0049ERR upload-pack: not our ref {oid}".encode()
            objects.append(entry)
            kind, data = entry
            if kind != 4:
                break
            oid = data[7:47].decode()
        shallow = f"0034shallow {oid}".encode() if kind == 1 else b""
        return packet("shallow-info") + shallow + b"0001" + object_pack(objects[::-1])

    def subtree_objects(self, repo, roots):
        # Reorder the reply and visit shared tree IDs once.
        pending = list(roots)
        seen = set()
        while pending:
            oid = pending.pop()
            if oid not in seen:
                seen.add(oid)
                yield self.git_object(repo, oid)
                pending.extend(row["sha"] for row in self.trees[repo, oid] if row["type"] == "tree")

    def walk(self, repo, sha, prefix=""):
        for row in self.trees[repo, sha]:
            path = prefix + row["path"]
            yield dict(row, path=path)
            if row["type"] == "tree":
                yield from self.walk(repo, row["sha"], path + "/")

    def respond(self, method, path, headers, body):
        if method == "POST" and path.endswith(".git/git-upload-pack"):
            repo = path[1 : -len(".git/git-upload-pack")]
            if (
                headers.get("Git-Protocol") != "version=2"
                or headers.get("Content-Type") != "application/x-git-upload-pack-request"
            ):
                return 400, b"", {}
            response_type = {"Content-Type": "application/x-git-upload-pack-result"}
            if body.startswith(packet("command=fetch")):
                wants = [oid.decode() for oid in re.findall(rb"want ([0-9a-f]{40})\n", body)]
                expected = packet("command=fetch") + b"0001"
                expected += b"".join(packet("want " + oid) for oid in wants)
                tail = packet("ofs-delta") + packet("no-progress") + packet("done") + b"0000"
                if len(wants) == 1 and body == expected + packet("deepen 1") + packet("filter tree:0") + tail:
                    return 200, self.pin_response(repo, wants[0]), response_type
                if len(wants) == 1 and body == expected + packet("filter tree:0") + tail:
                    oid = wants[0]
                    self.tree_wants.append((repo, oid))
                    entry = self.git_object(repo, oid)
                    if entry is None:
                        return 200, packet(f"ERR upload-pack: not our ref {oid}"), response_type
                    return 200, object_pack([entry]), response_type
                if body == expected + packet("filter blob:none") + tail:
                    self.tree_groups.append((repo, wants))
                    if not 1 <= len(wants) <= 16 or len(set(wants)) != len(wants):
                        return 400, b"", {}
                    if any((repo, oid) not in self.trees for oid in wants):
                        return 404, b"", {}
                    return 200, object_pack(list(self.subtree_objects(repo, wants))), response_type
                expected += tail
                self.batches.append((repo, wants))
                if not self.batch or body != expected or not wants or len(set(wants)) != len(wants):
                    return 400, b"", {}
                try:
                    blobs = [self.blobs[repo, oid] for oid in reversed(wants)]
                except KeyError:
                    return 404, b"", {}
                budget = 1 if len(blobs) > 96 else 3
                if len(blobs) > 256 or sum(map(len, blobs)) > budget << 20:
                    return 413, b"", {}
                return 200, pack_response(blobs), response_type
            # Validate packet framing, then honor the client's prefix filters.
            prefixes = re.findall(rb"ref-prefix ([^\n]+)\n", body)
            expected = packet("command=ls-refs") + b"0001"
            if packet("peel") in body:
                expected += packet("peel")
            expected += b"".join(packet("ref-prefix " + p.decode()) for p in prefixes) + b"0000"
            if body != expected:
                return 400, b"", {}
            refs = b"".join(
                packet(f"{sha} {name}")
                for (key, name), sha in self.refs.copy().items()
                if key == repo and name.encode().startswith(tuple(prefixes))
            )
            return 200, refs + b"0000", response_type
        path, _, query = path.partition("?")
        hit = re.fullmatch(r"/repos/([^/]+/[^/]+)/git/(trees|blobs)/(.+)", path)
        if hit:
            repo, kind, selector = hit.groups()
            selector = unquote(selector)
            if kind == "trees":
                names = [selector, "refs/heads/" + selector, "refs/tags/" + selector]
                sha = next((self.refs[repo, n] for n in names if (repo, n) in self.refs), selector)
                if (repo, sha) not in self.trees:
                    return 404, b"", {}
                if query == "recursive=1":
                    entries = list(self.walk(repo, sha))
                    truncated = self.truncate
                else:
                    entries = self.trees[repo, sha]
                    truncated = False
                data = json.dumps({"sha": sha, "tree": entries, "truncated": truncated}).encode()
                return 200, data, {"Content-Type": "application/json"}
            if headers.get("Accept") != "application/vnd.github.raw+json":
                return 406, b"", {}
            data = self.blobs.get((repo, selector))
        else:
            raw = re.fullmatch(r"/([^/]+/[^/]+)/([0-9a-f]{40})/(.+)", path)
            if not raw:
                return 404, b"", {}
            repo, commit, name = raw.groups()
            data = self.files.get((repo, commit), {}).get(unquote(name))
        if data is None:
            return 404, b"", {}
        if "Range" not in headers:
            return 200, data, {}
        span = re.fullmatch(r"bytes=(\d+)-(\d+)", headers["Range"])
        if not span:
            return 416, b"", {}
        low, high = map(int, span.groups())
        if low > high or low >= len(data):
            return 416, b"", {}
        # A satisfiable byte range can extend beyond the end of the object.
        high = min(high, len(data) - 1)
        return 206, data[low : high + 1], {"Content-Range": f"bytes {low}-{high}/{len(data)}"}
