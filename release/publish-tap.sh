#!/usr/bin/env bash
# Run from a release checkout with write access to the Homebrew tap.
set -euo pipefail

version=$(python3 release/package.py version)
repository=rgodha24/ghfs
formula=repos/rgodha24/homebrew-tap/contents/Formula/ghfs.rb
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

gh api "repos/$repository/releases/latest" > "$work/release.json"
gh release download "v$version" --repo "$repository" --pattern ghfs.rb --dir "$work"
python3 - "$work" "$version" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

work, version = Path(sys.argv[1]), sys.argv[2]
release = json.loads((work / "release.json").read_text())
if release["tag_name"] != f"v{version}":
    raise SystemExit("This checkout does not match the latest public release")
data = (work / "ghfs.rb").read_bytes()
assets = {item["name"]: item["digest"] for item in release["assets"]}
if assets["ghfs.rb"] != "sha256:" + hashlib.sha256(data).hexdigest():
    raise SystemExit("Published formula checksum mismatch")
if f'version "{version}"' not in data.decode():
    raise SystemExit("Published formula version mismatch")
for name, digest in assets.items():
    if name.endswith(".tar.xz") and (name not in data.decode() or digest.removeprefix("sha256:") not in data.decode()):
        raise SystemExit(f"Missing URL or checksum for {name}")
PY

sha=$(gh api "$formula" --jq .sha)
if [[ $(git hash-object "$work/ghfs.rb") == "$sha" ]]; then
    echo "Homebrew already has ghfs $version"
    exit 0
fi
gh api --method PUT "$formula" -f "message=ghfs $version" -f "sha=$sha" \
    -f "content=$(base64 < "$work/ghfs.rb" | tr -d '\n')" --jq .commit.html_url
